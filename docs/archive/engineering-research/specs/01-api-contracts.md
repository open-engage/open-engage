---
title: "Open-Engage v0.1 — API Contracts, Error Taxonomy, Ingest & Webhook Wire Formats"
status: "Authoritative for HTTP/JSON contracts; owned by Spec Agent 1"
date: 2026-12-28
inputs:
  - docs/specs/00-SPEC-INDEX.md
  - docs/research/audit/FINAL-ACTION-PLAN.md
  - docs/research/audit/03-stack-simplification.md
  - docs/research/audit/04-product-verdict.md
  - docs/research/05-MVP-AND-ROADMAP-V2.md
---

# Open-Engage v0.1 — API Contracts

This document is the complete v0.1 HTTP/JSON contract for the single `openengage` binary. It is subordinate only to `docs/specs/00-SPEC-INDEX.md` (scope lock, naming, API surface) and `docs/research/audit/FINAL-ACTION-PLAN.md`. Where this document adds a detail that `00-SPEC-INDEX.md` leaves open, the detail is stated explicitly and listed in §17 (Open questions).

**Alignment with the authoritative DDL.** `docs/specs/02-database-schema.sql` is authoritative for tables and column names. Every JSON object contract in §3 is aligned to its columns (derived, non-column API fields are marked in the field tables); §3.16 lists the exact table/column mapping. One table required by this contract is not yet in the DDL: `app.idempotency_keys` (see §17). `docs/specs/04-security-and-reliability.md` owns authz/security/limits; conflicts with its earlier drafts are listed in §17.

---

## 0. Mandatory invariants encoded in this contract

These are hard constraints from the audit and `00-SPEC-INDEX.md`. They are normative wherever they appear below.

| Invariant | Contract mechanism | Contract location |
|---|---|---|
| **No silent failure** | Every ingest call returns an explicit body; batch returns per-record `errors[]`; duplicate ingest returns `409 duplicate_event` (single) or an `errors[]` entry (batch); provider webhooks return `2xx` only after durable persist; no code path returns `200` with a hidden failure. | §2, §4, §13 |
| **No duplicate logical send** | `send_ledger.message_id` is deterministic; `idempotency_key` is `UNIQUE`; one ledger row per logical send; ambiguous `sending` is reconciled, never blind-retried. | §3.7, §9 |
| **Mandatory micro-batching ≥ 50 events/tx** | Ingest writes validate → `ingest_dedupe` → `events` → dirty-user upsert → outbox/signals in **one transaction**; the server batches concurrent requests into transactions of **at least 50 events** (up to **500 events** or 5 ms wait, whichever first). A request is acknowledged only after its transaction commits. | §4.1 |
| **Two policy gates** | `SendPolicyGate` (journeys + API sends): suppression → consent → global cross-journey cap → per-channel cap → quiet hours hold/reschedule with jitter + re-check → provider 429/`Retry-After`. `ActivationPolicyGate` (webhooks/destinations): consent + suppression + erasure blocklist only. | §9, §10 |
| **Unmerge scope** | Last deterministic merge only, ≤ 30 days, provenance-based, refuses if either profile is erased; does not reverse sends or audience uploads; emits an audit event. | §6.6 |
| **PII vault + key-destruction ledger outside backups** | PII values are encrypted with a per-user DEK wrapped by an env/external master key that is never stored in the DB or backups; key destruction is recorded in the key-destruction ledger outside the backup set; erasure canary reads prove unreadability. | §11, §3.10 |
| **30-day default retention** | Raw `events` retention default **30 days** (`OPENENGAGE_RAW_RETENTION_DAYS`, 7–90). Retention purge supports `dry_run` with counts. Events older than retention are rejected at ingest (`422 event_out_of_retention`). | §1.10, §11.4, §12 |
| **Single tenant** | One organization self-hosts one instance (multi-tenancy `OUT_OF_SCOPE_V1`); there is no workspace column or parameter; a missing object returns `404`. | §1.3, §1.4 |

---

## 1. API overview and shared conventions

### 1.1 Base URL and versioning

| Item | v0.1 contract |
|---|---|
| Default base URL | `http://localhost:8080` (`openengage serve`, listen address `OPENENGAGE_HTTP_ADDR=:8080`) |
| Versioned API prefix | `/v1` — every product API path starts with `/v1/` |
| Non-versioned operational paths | `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /openapi.json` |
| Provider webhooks | `POST /webhooks/providers/ses`, `POST /webhooks/providers/twilio` |
| Unsubscribe | `GET /unsubscribe/{token}`, `POST /unsubscribe/{token}` (README/email links; see §13.3) |
| API version string | `v1` in the path; OpenAPI `info.version` is `0.1.0` |
| Path matching | Exact match. Unknown paths return `404` Problem Details with `code: "not_found"`. Unknown methods on a known path return `405` with `Allow` header and `code: "method_not_allowed"`. A trailing slash is a different path and returns `404`. |
| TLS | Terminated by the operator's reverse proxy in v0.1; the app listens on plain HTTP inside the compose network. Webhook destinations and email/SMS provider endpoints are called over HTTPS. |

**Endpoint inventory (all endpoints in `00-SPEC-INDEX.md` §5 plus the additions listed in §17):**

| Area | Endpoints | Spec section |
|---|---|---|
| Ingest | `POST /v1/identify`, `/v1/track`, `/v1/page`, `/v1/screen`, `/v1/group`, `/v1/alias`, `/v1/batch` | §4.2–§4.8 |
| Profiles | `GET /v1/profiles/{user_id}`, `GET /v1/profiles/{user_id}/events`, `DELETE /v1/profiles/{user_id}`, `POST /v1/profiles/merge`, `POST /v1/profiles/merges/{merge_id}/unmerge`, `POST /v1/profiles/{user_id}/suppress`, `POST /v1/profiles/{user_id}/export`, `GET /v1/profiles/{user_id}/export/{export_id}`, `GET /v1/exports/{export_id}` | §6.1–§6.9 |
| Consents | `POST /v1/profiles/{user_id}/consents`, `GET /v1/profiles/{user_id}/consents` | §6.10–§6.11 |
| Segments | `POST /v1/segments`, `GET /v1/segments`, `GET /v1/segments/{segment_id}`, `PATCH /v1/segments/{segment_id}`, `DELETE /v1/segments/{segment_id}`, `POST /v1/segments/{segment_id}/preview`, `GET /v1/segments/{segment_id}/members`, `POST /v1/segments/{segment_id}/members`, `POST /v1/segments/{segment_id}/snapshot`, `POST /v1/segments/{segment_id}/reconcile`, `POST /v1/segments/{segment_id}/export`, `GET /v1/segments/{segment_id}/export/{export_id}` | §7.4 |
| Journeys | `POST /v1/journeys`, `GET /v1/journeys`, `GET /v1/journeys/{journey_id}`, `PUT /v1/journeys/{journey_id}`, `POST /v1/journeys/{journey_id}/validate`, `POST /v1/journeys/{journey_id}/activate`, `POST /v1/journeys/{journey_id}/pause`, `POST /v1/journeys/{journey_id}/trigger`, `GET /v1/journeys/{journey_id}/runs`, `GET /v1/journey-runs/{run_id}`, `POST /v1/journey-runs/{run_id}/cancel` | §8.9 |
| Templates & messages | `POST /v1/templates`, `GET /v1/templates`, `GET /v1/templates/{template_id}`, `POST /v1/templates/{template_id}/preview`, `POST /v1/messages/send`, `GET /v1/messages` | §9.3, §9.5 |
| Destinations | `POST /v1/destinations`, `GET /v1/destinations`, `GET /v1/destinations/{destination_id}`, `PATCH /v1/destinations/{destination_id}`, `DELETE /v1/destinations/{destination_id}`, `POST /v1/destinations/{destination_id}/test`, `GET /v1/destinations/{destination_id}/deliveries`, `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` | §10.1 |
| Imports | `POST /v1/imports`, `GET /v1/imports`, `GET /v1/imports/{import_id}`, `POST /v1/imports/{import_id}/pause`, `POST /v1/imports/{import_id}/resume`, `POST /v1/imports/{import_id}/cancel`, `GET /v1/imports/{import_id}/errors`, `GET /v1/imports/{import_id}/errors/export`, `GET /v1/imports/{import_id}/report` | `03-migration-and-import.md` §8 |
| Privacy | `POST /v1/privacy/erasure`, `GET /v1/privacy/erasure`, `GET /v1/privacy/erasure/{request_id}`, `POST /v1/privacy/retention/purge` | §11.1–§11.4 |
| Admin/ops | `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /openapi.json`, `GET /v1/limits`, `GET /v1/usage`, `GET /v1/audit-log` | §12 |
| Analytics | `GET /v1/analytics/event-volume` | §21 |
| Provider webhooks | `POST /webhooks/providers/ses`, `POST /webhooks/providers/twilio` | §13.1–§13.2 |
| Unsubscribe | `GET /unsubscribe/{token}`, `POST /unsubscribe/{token}` | §13.3 |

### 1.2 JSON conventions

- Request and response bodies are UTF-8 JSON. Admin and profile/segment/journey/template/message/destination/privacy/admin responses use **snake_case** (`event_id`, `occurred_at`, `user_id`).
- **camelCase is used only inside the Segment-compatible ingest payload** (`userId`, `anonymousId`, `messageId`, `timestamp`, `properties`, `traits`, `context`, `event`, `name`, `groupId`, `previousId`). See §4.
- Timestamps are RFC 3339 date-times in UTC with a trailing `Z`, e.g. `2026-12-28T10:00:00Z`. Inputs with offsets are accepted and normalized to UTC; outputs are always UTC with `Z`. Postgres stores `timestamptz`. (RFC 3339: Context7 `/websites/rfc-editor_rfc`, https://www.rfc-editor.org/rfc/rfc3339.html)
- Durations inside rules, waits and triggers use ISO 8601 duration strings (`P7D`, `PT1H`, `P30D`). Integer durations in field names carry a unit suffix (`_seconds`, `_ms`, `_days`).
- IDs are opaque strings. `segment_id`, `journey_id`, `run_id`, `template_id`, `destination_id`, `merge_id`, `export_id`, `delivery_id`, `job_id`, and `entry_id` (audit) are lowercase UUID v7 strings. `user_id` is an opaque string matching `^usr_[0-9a-f]{32}$` by convention. `message_id` is 64 lowercase hex characters (§9.1). `event_id` is a UUID v7: the client `messageId` when it is a valid UUID, otherwise a server-generated UUID v7 (the raw `messageId` is preserved in `events.events.message_id`, ≤ 100 chars). Internal numeric primary keys are never exposed.
- JSON responses always include every field documented for the object; a field with no value is `null` (not omitted), except where a field is explicitly documented as "present only when …".
- Clients must ignore unknown response fields. Unknown query parameters are ignored. Unknown body fields on admin endpoints are rejected with `422 invalid_payload` (field-level `errors[]` entry naming the field). Ingest behaves per §4.10.
- Every `201 Created` response includes a `Location` header with the resource path, e.g. `Location: /v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7`.
- JSON body nesting depth is limited to 32; deeper bodies return `422 invalid_payload`.

### 1.3 Authentication and API key scopes

Every `/v1/*` endpoint requires an API key (provider callbacks live under `/webhooks/providers/*` and use provider signatures, §13):

```
Authorization: Bearer <api_key>
```

On ingest endpoints only (`/v1/identify`, `/v1/track`, `/v1/page`, `/v1/screen`, `/v1/group`, `/v1/alias`, `/v1/batch`) the SDK write key is also accepted as:

```
X-Write-Key: <api_key>
```

and as HTTP Basic auth for compatibility with Segment HTTP clients (the write key is the username; the password is empty):

```
Authorization: Basic base64(<write_key>:)
```

Precedence: if `Authorization` is present it wins over `X-Write-Key`; a `Basic` `Authorization` header is decoded and the username (before the first `:`) is used as the API key. Malformed Basic credentials or an empty username → `401 invalid_api_key`. `X-Write-Key` and Basic auth are ignored on non-ingest routes. A missing credential returns `401 missing_credentials`; an unknown or revoked key returns `401 invalid_api_key`. API keys are hashed at rest (`app.api_keys`) and are never logged.

**Scopes (exactly 5).** Open-Engage v0.1 is single-tenant: one organization self-hosts one instance; multi-tenancy is `OUT_OF_SCOPE_V1`. Each API key carries a subset of these five scopes; every endpoint checks the scope named in its spec (never a workspace). `GET /metrics` requires `read` unless `OPENENGAGE_METRICS_PUBLIC=true` (then unauthenticated).

| Scope | Grants |
|---|---|
| `ingest:write` | All ingest endpoints (`/v1/identify`, `/v1/track`, `/v1/page`, `/v1/screen`, `/v1/group`, `/v1/alias`, `/v1/batch`) |
| `read` | All `GET` endpoints (profiles/events, consents, segments + preview/members, journeys + runs, templates + preview, messages, destinations + deliveries, imports list/detail/errors/errors-export/report, exports download/poll, privacy erasure list/detail, audit log, limits, usage, analytics event volume) and `GET /metrics` (unless public) |
| `admin` | Mutating admin endpoints except erasure/imports: profile merge/unmerge/suppress, consents `POST`, segment create/update/delete/members/snapshot/reconcile/export-create, journey create/update/activate/pause/trigger/cancel, template create, message send, destination create/update/delete/test/replay, DSAR export create |
| `import:manage` | Import writes: `POST /v1/imports`, `POST /v1/imports/{import_id}/pause`, `/resume`, `/cancel`. Import GETs (list, detail, errors, errors/export, report) require `read` (per `00-SPEC-INDEX.md` §4 and `03-migration-and-import.md` §8). |
| `privacy:erase` | `DELETE /v1/profiles/{user_id}`, `POST /v1/privacy/erasure`, `POST /v1/privacy/retention/purge` |

**Old → new scope mapping (historical; removed scopes must not be issued):**

| Old scope(s) | New scope |
|---|---|
| `ingest:write` | `ingest:write` |
| `profiles:read`, `segments:read`, `journeys:read`, `templates:read`, `messages:read`, `destinations:read`, `consents:read`, `privacy:read`, `audit:read` | `read` |
| `profiles:write`, `profiles:export`, `consents:write`, `segments:write`, `segments:export`, `journeys:write`, `journeys:run`, `templates:write`, `messages:write`, `destinations:write` | `admin` |
| `profiles:delete`, `privacy:write` | `privacy:erase` |
| `imports:read` | `read` |
| `imports:write` | `import:manage` |
| `workspaces:read` | removed (no workspaces endpoint) |
| `usage:read`, `ops:read` | `read` (`/v1/limits` + `/v1/usage` require `read`; `/metrics` requires `read` unless `OPENENGAGE_METRICS_PUBLIC=true`) |

**Role bundles (creator-role ceiling for API keys).** A key's scopes must be a subset of the scopes allowed for the dashboard user who created it; endpoints then check the key's scope. Single-organization RBAC remains for dashboard users (`owner`/`admin`/`member` in `app.roles`, keyed by `user_id` alone):

| Role | Default scopes |
|---|---|
| `owner` | All 5 scopes |
| `admin` | `read`, `admin`, `import:manage`, `privacy:erase` |
| `member` | `ingest:write`, `read` |

A key lacking a required scope gets `403 insufficient_scope` with `detail` naming the required scope.

**Unauthenticated endpoints:** `GET /healthz`, `GET /readyz`, `GET /openapi.json`, `GET|POST /unsubscribe/{token}` (signed token), `POST /webhooks/providers/ses` and `POST /webhooks/providers/twilio` (provider signature verification, §13).

### 1.4 Single-tenant scoping

- v0.1 is single-tenant (`MULTI_TENANCY = OUT_OF_SCOPE_V1`): one company self-hosts one instance with one organization. There is no workspace entity, no workspace column on any table, and no workspace parameter in any path, query, body or header; a tenant-scoping field in an admin body is an unknown field (`422 invalid_payload`).
- Organization settings that need storage live in the singleton KV tables `app.settings` / `app.limits` (keyed by key alone); everything else is env/config. No drift from the DDL: `02-database-schema.sql` has no workspaces table.
- `GET /v1/workspaces` was removed: the route returns `404 not_found` like any unknown path.
- A missing object returns `404` with the resource-specific not-found code (e.g. `segment_not_found`), never `403` for existence.

### 1.5 Request IDs

| Header | Direction | Behaviour |
|---|---|---|
| `X-Request-Id` | Request (optional) | Accepted if it matches `^[A-Za-z0-9._:-]{1,128}$`. Otherwise ignored. |
| `X-Request-Id` | Response (always) | Echoes the accepted client value, or a server-generated UUID v7. |
| Problem Details `request_id` | Response body | Same value as `X-Request-Id`. |
| Problem Details `instance` | Response body | `urn:openengage:request:<request_id>`. |
| Logs | Internal | Every log line for the request carries `request_id`. |

### 1.6 Idempotency

**Ingest (primary mechanism).** The body's `messageId` is the idempotency key. `events.events.event_id` and `events.ingest_dedupe.event_id` are UUIDs: the client `messageId` is used as `event_id` when it is a valid UUID, otherwise a UUID v7 is generated and the raw `messageId` is stored in `message_id`. Dedupe keys are `(event_id)` (PK) and `(message_id)` (partial unique index) in `events.ingest_dedupe`, for the dedupe window: **24 hours** by default (registry key `ingest.dedupe_window_hours`, allowed 24–72 hours). Dedupe is applied with `INSERT … ON CONFLICT DO NOTHING` in the same transaction as the event insert. Accepted rows also store a versioned canonical content fingerprint (`content_version`, currently `1`, and a 32-byte SHA-256 `content_hash`) used to distinguish an identical replay (`duplicate_event`) from a changed payload under the same `messageId` (negotiated v2 batch: rejected `id_conflict`; v1 batch and single ingest keep `duplicate_event`). Identity values (`userId`, `anonymousId`, `groupId`, `previousId`) contribute to the hash; classified PII fields are stripped from its input, but excluding classified fields is **not an anonymity guarantee** because remaining fields and identity values can still be correlated or guessed; fingerprints are internal dedupe evidence, not for display or export. The dedupe window's `expires_at` is a **minimum retention boundary**, not immediate deletion: rows may outlive `expires_at` until physical cleanup purges them, and after physical purge the same `messageId` is no longer known to dedupe and may create a new effect. Pre-migration rows carry NULL fingerprint columns and conservatively keep `duplicate_event` behavior (never `id_conflict`).

| Endpoint | First request | Duplicate inside the window | Duplicate after window |
|---|---|---|---|
| `/v1/identify`, `/track`, `/page`, `/screen`, `/group`, `/alias` | `200` with `{"accepted":true,"duplicate":false,...}` | `409 duplicate_event` (Problem Details, `errors[0].field = "messageId"`) | Treated as a new event |
| `/v1/batch` | `202` with counts | Record counted in `duplicates`, entry in `errors[]` with `code: "duplicate_event"` | Treated as a new event |

If `messageId` is omitted, the server generates a UUID v7 `event_id` and the event cannot be deduplicated. The response returns both `event_id` and `message_id` (`null` when omitted).

**Ambiguous-outcome retry budget (A01).** A queued SDK records `first_attempt_at` persistently *before* the first network attempt for a row. If that attempt's outcome is ambiguous (network error, timeout, `5xx`, or a malformed/unreadable `2xx` receipt — §2.4), the row may be retried with the **same** `messageId` only until `first_attempt_at + dedupe window − safety margin`, where the dedupe window defaults to 24 h (registry `ingest.dedupe_window_hours`, §4.9) and the safety margin defaults to **5 minutes**. Retries never mint a new `messageId` for the same row. This budget is deliberately distinct from the local *unattempted* queue TTL (05 §2.5, default 30 d): a never-attempted row is bounded by the TTL and the server retention window, while an attempted-but-ambiguous row is bounded by the shorter dedupe-derived deadline. After the ambiguous-retry deadline passes, the server no longer guarantees the retry is deduplicated, so the SDK must surface the row as expired-ambiguous (operator-visible, `onError`) instead of silently resending under a new ID; financial events reconcile through the customer backend's source outbox (A02/A07), not by client guessing. Single ingest endpoints have no receipt negotiation and remain v1 (§4.1); this budget still applies to their queued-SDK retries.

**Admin writes (optional `Idempotency-Key` header).** The single-process runtime supports `POST`, `PUT`, `PATCH` and `DELETE` under `/v1/*` except ingest and imports. Requests are limited to 1 MiB, or 5 MiB for static member CSV uploads.

| Rule | Behaviour |
|---|---|
| Header format | `Idempotency-Key: <key>`, 1–255 visible ASCII characters (`^[\x21-\x7e]{1,255}$`). Invalid → `422 invalid_payload` (field `Idempotency-Key`). |
| Scope | A key is unique across the instance. The server authenticates before lookup and binds the key to actor, effective scopes, method, path and raw request body. |
| Replay | A matching request within 24 hours receives the recorded status and body with `Idempotent-Replayed: true`. A destination signing secret appears only on the original response. |
| Conflict | Different binding returns `409 idempotency_key_conflict`. |
| In flight | Requests sharing a key wait up to five seconds within one process. A timeout returns `409 idempotency_in_progress` with `Retry-After: 1`. |
| Caching | The server records bounded JSON 2xx and 4xx handler responses up to 1 MiB and empty 204 responses. Unknown-length, oversized and 5xx responses bypass storage. A crash or storage failure after the operation commits can leave no replay record. |
| Storage | `app.idempotency_keys` (§3.16; DDL in `02-database-schema.sql`): `(key)` unique, `method`, `path`, `request_hash`, `status_code`, `response_body`, `created_at`, `expires_at`. |

### 1.7 Rate-limit headers

Every response on a rate-limited endpoint (all endpoints except `/healthz` and `/readyz`, which are rate-limited but omit these headers) carries:

| Header | Meaning |
|---|---|
| `X-RateLimit-Limit` | Limit of the tightest applicable bucket for this request (integer). |
| `X-RateLimit-Remaining` | Remaining capacity in that bucket after this request (integer, ≥ 0). |
| `X-RateLimit-Reset` | Unix epoch seconds (integer) when that bucket resets. |
| `Retry-After` | Only on `429`: integer seconds (≥ 1) until the earliest exhausted bucket has capacity. RFC 9110 also allows an HTTP-date; Open-Engage always sends integer seconds. (Context7 `/websites/rfc-editor_rfc`, https://www.rfc-editor.org/rfc/rfc9110.html) |

On `429`, the body is RFC 9457 Problem Details with `code: "rate_limited"` (request-rate limit) or `code: "quota_exceeded"` (event quota / monthly quota). Limits are single-instance and are mirrored in `GET /v1/limits` (§12.5, §14).

### 1.8 Pagination

All list `GET` endpoints accept:

| Query param | Type | Default | Constraints |
|---|---|---|---|
| `limit` | integer | `50` | Min 1, max 200; values > 200 → `422 invalid_payload`; values ≤ 0 → `422 invalid_payload` |
| `cursor` | string | none | Opaque token returned as `next_cursor`; invalid or malformed → `422 invalid_cursor` |

Response shape (exactly two top-level keys):

```json
{
  "data": [ ],
  "next_cursor": "eyJ2IjoxLCJzb3J0IjoiY3JlYXRlZF9hdCIsImxhc3QiOiIyMDI2LTEyLTI4VDA5OjU5OjU5WiIsImlkIjoiMDE5NGIyYzMtZDRlNS03ZjZhLThiOWMtZDBkMWYyYTNiNGM3In0"
}
```

`next_cursor` is `null` on the last page. Cursors are opaque, signed with an HMAC derived from the master key, encode the sort key and the last item's ID/value; a tampered, expired, or invalid cursor returns `422 invalid_cursor` (exact format in `04-security-and-reliability.md` §3.2). Default ordering is newest first (`created_at DESC, <pk> DESC`), except events (`occurred_at DESC, event_id DESC`) and audit log (`created_at DESC, entry_id DESC`).

### 1.9 Content types, size limits and validation boundaries

| Endpoint class | Accepted `Content-Type` | Max body | Exceed behaviour |
|---|---|---|---|
| Ingest single (`/v1/identify`, `/track`, `/page`, `/screen`, `/group`, `/alias`) | `application/json` (charset optional) | **32,768 bytes** (32 KB) | `413 payload_too_large` |
| Ingest batch (`/v1/batch`) | `application/json` | **512,000 bytes** (500 KB) envelope; **32,768 bytes** per event; max **2,500** events | Envelope > 512,000 → `413 payload_too_large`; > 2,500 events → `422 invalid_payload`; an individual event > 32,768 → per-record `errors[]` entry `code: "payload_too_large"` (HTTP `202`) |
| Admin JSON endpoints (`/v1/*`) | `application/json` | **1,048,576 bytes** (1 MiB) default; journey `POST`/`PUT` **262,144 bytes** (256 KiB) | `413 payload_too_large` |
| Static segment CSV (`POST /v1/segments/{segment_id}/members`) | `text/csv` | **5,242,880 bytes** (5 MiB); max **100,000** data rows | `413 payload_too_large` (bytes) / `422 invalid_payload` (> rows) |
| Provider webhooks (`/webhooks/providers/*`) | SES: `text/plain` or `application/json`; Twilio: `application/x-www-form-urlencoded` | **1,048,576 bytes** (1 MiB) | `413 payload_too_large` |
| Unsubscribe | `application/x-www-form-urlencoded` (POST) | 4,096 bytes | `413 payload_too_large` |

Rules:

- A missing or different `Content-Type` on a body-bearing request returns `415 unsupported_media_type`.
- The wire limits are enforced on the raw request body length in bytes before JSON parsing.
- `messageId` max **100 characters**; `userId`/`anonymousId` max **256 characters**; event type max **100 characters** matching `^[a-z][a-z0-9_]*$` (snake_case); property keys max **256 characters**; max **500** top-level keys per `properties` object; JSON nesting depth max **32** (`422 invalid_payload` with `errors[].code = "max_depth_exceeded"`); HTTP header size max 64 KB.
- The Segment "32 KB/request, 500 KB/batch, 32 KB/event, 2,500 events/batch, messageId < 100 chars" limits are the v0.1 contract (Context7 `/websites/twilio_segment`, https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/http-api).

### 1.10 Time semantics

- `occurred_at` = client `timestamp` if supplied, otherwise the server `received_at`.
- `received_at` = server clock at transaction commit (`clock_timestamp()`, UTC).
- `timestamp` must be ≤ `received_at + 300 seconds`; later timestamps are rejected with `422 invalid_timestamp`.
- `timestamp` older than the instance raw retention window (`now − OPENENGAGE_RAW_RETENTION_DAYS`, default 30 days, range 7–90) is rejected with `422 event_out_of_retention`.
- All server time comparisons in job claiming, lease expiry, waiters and rule windows use `clock_timestamp()`, never `now()` (transaction start time).

---

## 2. Error taxonomy (RFC 9457)

### 2.1 Shape

Every non-2xx response (except `GET /metrics` which uses Prometheus text only on 200) has:

```
Content-Type: application/problem+json
```

Body (all fields always present):

| Field | Type | Meaning |
|---|---|---|
| `type` | string (URI) | Stable problem-type URI: `https://docs.openengage.dev/problems/<code>` |
| `title` | string | Short human-readable summary, stable per code |
| `status` | integer | HTTP status code; must equal the response status |
| `detail` | string | Occurrence-specific explanation, safe to show to an operator; never contains PII |
| `instance` | string | `urn:openengage:request:<request_id>` |
| `code` | string | Machine-readable code from §2.3 |
| `request_id` | string | Same value as `X-Request-Id` |
| `errors` | array | Zero or more `{ "field": string, "code": string, "message": string }` entries; `[]` when not field-specific |

The base members `type`, `title`, `status`, `detail`, `instance` are RFC 9457 Problem Details. The `code`, `request_id` and `errors` members are extension members. (Context7 `/websites/rfc-editor_rfc`, https://www.rfc-editor.org/rfc/rfc9457.html — media type `application/problem+json`, default `type` `about:blank`; Open-Engage always sets an explicit `type`.)

### 2.2 Exact examples per status code

**400 Bad Request** — malformed envelope (`code: "invalid_json"` or `"invalid_payload"` or `"missing_identity"`):

```json
{
  "type": "https://docs.openengage.dev/problems/missing_identity",
  "title": "Missing identity",
  "status": 400,
  "detail": "Neither userId nor anonymousId was provided.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "missing_identity",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "userId",
      "code": "missing_identity",
      "message": "at least one of userId or anonymousId is required"
    }
  ]
}
```

**401 Unauthorized** — missing or invalid credentials (`code: "missing_credentials"` or `"invalid_api_key"`):

```json
{
  "type": "https://docs.openengage.dev/problems/invalid_api_key",
  "title": "Invalid API key",
  "status": 401,
  "detail": "The supplied API key is unknown or revoked.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "invalid_api_key",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

**403 Forbidden** — scope/role/policy failure (`code: "insufficient_scope"` or `"forbidden"`):

```json
{
  "type": "https://docs.openengage.dev/problems/insufficient_scope",
  "title": "Insufficient scope",
  "status": 403,
  "detail": "The API key is missing the required scope 'admin'.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "insufficient_scope",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "",
      "code": "insufficient_scope",
      "message": "required scope: admin"
    }
  ]
}
```

**404 Not Found** — unknown resource (`code` is resource-specific, e.g. `"segment_not_found"`; unknown ids return the same):

```json
{
  "type": "https://docs.openengage.dev/problems/segment_not_found",
  "title": "Segment not found",
  "status": 404,
  "detail": "No segment with segment_id '0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7' exists.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "segment_not_found",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

**409 Conflict** — duplicate event, state conflict, re-entry blocked, merge conflict:

```json
{
  "type": "https://docs.openengage.dev/problems/duplicate_event",
  "title": "Duplicate event",
  "status": 409,
  "detail": "An event with messageId '022bb90c-bbac-11e4-8dfc-aa07a5b093db' was already accepted within the dedupe window.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "duplicate_event",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "messageId",
      "code": "duplicate_event",
      "message": "event_id already accepted at 2026-12-28T09:59:59Z"
    }
  ]
}
```

**410 Gone** — the profile was erased (`code: "user_erased"`):

```json
{
  "type": "https://docs.openengage.dev/problems/user_erased",
  "title": "User erased",
  "status": 410,
  "detail": "The profile for user_id 'usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5' has been erased and cannot be read or modified.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "user_erased",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

**413 Payload Too Large**:

```json
{
  "type": "https://docs.openengage.dev/problems/payload_too_large",
  "title": "Payload too large",
  "status": 413,
  "detail": "Request body is 41234 bytes; the maximum for this endpoint is 32768 bytes.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "payload_too_large",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "",
      "code": "payload_too_large",
      "message": "limit: 32768 bytes"
    }
  ]
}
```

**415 Unsupported Media Type**:

```json
{
  "type": "https://docs.openengage.dev/problems/unsupported_media_type",
  "title": "Unsupported media type",
  "status": 415,
  "detail": "Content-Type 'text/plain' is not accepted by POST /v1/track; use application/json.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "unsupported_media_type",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "Content-Type",
      "code": "unsupported_media_type",
      "message": "expected application/json"
    }
  ]
}
```

**422 Unprocessable Entity** — semantic/schema validation (`invalid_rule`, `invalid_payload`, `schema_violation`, `invalid_journey`, `invalid_template`, `consent_required`, `recipient_suppressed`, `invalid_cursor`, etc.):

```json
{
  "type": "https://docs.openengage.dev/problems/invalid_rule",
  "title": "Invalid segment rule",
  "status": 422,
  "detail": "The segment rule failed validation (2 errors).",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "invalid_rule",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "rule.children[1].window",
      "code": "invalid_window",
      "message": "window must be an ISO-8601 duration between P1D and P90D"
    },
    {
      "field": "rule.children[2]",
      "code": "rule_depth_exceeded",
      "message": "rule depth 9 exceeds the maximum depth of 8"
    }
  ]
}
```

**429 Too Many Requests** — `rate_limited` (request rate) or `quota_exceeded` (event quota):

```json
{
  "type": "https://docs.openengage.dev/problems/rate_limited",
  "title": "Rate limited",
  "status": 429,
  "detail": "Request rate limit exceeded for scope 'api.requests' (600 per minute). Retry in 7 seconds.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "rate_limited",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

Response headers on that example: `X-RateLimit-Limit: 600`, `X-RateLimit-Remaining: 0`, `X-RateLimit-Reset: 1798452007`, `Retry-After: 7`.

**500 Internal Server Error**:

```json
{
  "type": "https://docs.openengage.dev/problems/internal_error",
  "title": "Internal server error",
  "status": 500,
  "detail": "An unexpected error occurred. Quote request_id when contacting support.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "internal_error",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": []
}
```

**503 Service Unavailable** — readiness failure, backpressure, or pending migrations:

```json
{
  "type": "https://docs.openengage.dev/problems/service_unavailable",
  "title": "Service unavailable",
  "status": 503,
  "detail": "Readiness check failed: database migrations are pending. Run 'openengage migrate'.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "service_unavailable",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    {
      "field": "migrations",
      "code": "service_unavailable",
      "message": "schema version 2026122800 is not applied"
    }
  ]
}
```

### 2.3 Error code catalogue

| Code | HTTP | When | Retryable by client |
|---|---|---|---|
| `missing_credentials` | 401 | No `Authorization` (and no `X-Write-Key` on ingest) | No |
| `invalid_api_key` | 401 | Unknown/revoked key | No |
| `invalid_signature` | 401 | Provider webhook or unsubscribe token signature invalid/expired | No |
| `insufficient_scope` | 403 | Key lacks required scope | No |
| `forbidden` | 403 | Role policy denies the action | No |
| `financial_source_untrusted` | 403 | Untrusted source sent `track` `order_completed`/`order_refunded` while `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` is configured (§4.10) | No |
| `invalid_json` | 400 | Body is not valid JSON | No |
| `invalid_payload` | 400 / 422 | Wrong shape/types, unknown field, invalid enum, bad limit | No |
| `missing_identity` | 400 | Ingest without `userId` and `anonymousId` | No |
| `invalid_timestamp` | 422 | Timestamp unparseable or > now + 300 s | No |
| `event_out_of_retention` | 422 | `occurred_at` older than the raw retention window (canonical code) | No |
| `event_too_old` | 422 | Registered alias of `event_out_of_retention` (same condition). Open-Engage emits `event_out_of_retention`; `event_too_old` is accepted as a synonym in documentation and client handling. | No |
| `payload_too_large` | 413 / per-record | Body or event exceeds a size limit | No |
| `unsupported_media_type` | 415 | Wrong `Content-Type` | No |
| `schema_violation` | 422 / per-record | Strict event schema failed | No |
| `invalid_cursor` | 422 | Malformed/expired cursor | No |
| `destination_url_blocked` | 422 | Destination URL rejected by SSRF policy; `errors[].code` is the SSRF reason (`private_address`, `link_local_address`, `loopback_address`, `hostname_blocked`, `denied_network`, `scheme_not_allowed`, `userinfo_not_allowed`, `port_not_allowed`, `egress_not_allowlisted`, `dns_resolution_failed`) | No |
| `rate_limited` | 429 | API request-rate limit exceeded | Yes, after `Retry-After` |
| `quota_exceeded` | 429 | Event quota (per-window or monthly) exceeded | Yes, after `Retry-After` |
| `duplicate_event` | 409 on single ingest / per-record | Same `messageId`/`event_id` within dedupe window (same content, v1/single, or legacy NULL fingerprint); never a whole-batch 409 duplicate outcome | No (treat as success) |
| `id_conflict` | per-record (negotiated v2 batch `202`) | Same `messageId` within dedupe window with changed canonical content (§1.6, §4.8); single and unnegotiated v1 keep `duplicate_event` | No |
| `idempotency_key_conflict` | 409 | `Idempotency-Key` reused with a different request | No |
| `idempotency_in_progress` | 409 | Same `Idempotency-Key` is still being processed | Yes, after 1 s |
| `profile_not_found` | 404 | Unknown `user_id` | No |
| `segment_not_found` | 404 | Unknown `segment_id` | No |
| `journey_not_found` | 404 | Unknown `journey_id` | No |
| `journey_run_not_found` | 404 | Unknown `run_id` | No |
| `template_not_found` | 404 | Unknown `template_id` | No |
| `destination_not_found` | 404 | Unknown `destination_id` | No |
| `erasure_request_not_found` | 404 | Unknown erasure `request_id` | No |
| `merge_not_found` | 404 | Unknown `merge_id` | No |
| `export_not_found` | 404 | Unknown `export_id` | No |
| `delivery_not_found` | 404 | Unknown outbound `delivery_id` | No |
| `not_found` | 404 | Unknown route | No |
| `method_not_allowed` | 405 | Wrong HTTP method for a known route | No |
| `user_erased` | 410 | Profile erased; read/modify refused | No |
| `export_expired` | 410 | Export file past `expires_at` | No |
| `identity_quarantined` | 202 (per-record, informational) | Shared-identifier conflict; record accepted and quarantined | No |
| `export_not_ready` | 409 | Export is still queued/running | Yes, poll |
| `export_failed` | 409 | Export job failed | No |
| `delivery_not_replayable` | 409 | Delivery is `pending` or `delivered` | No |
| `merge_conflict` | 409 | Invalid merge (same profile, already merged, etc.) | No |
| `unmerge_not_latest` | 409 | Merge is not the latest deterministic merge for that profile | No |
| `unmerge_window_expired` | 409 | Merge is older than 30 days | No |
| `journey_not_active` | 409 | Journey is not in `active` status | No |
| `journey_reentry_blocked` | 409 | Re-entry policy blocks a new run | No |
| `journey_trigger_mismatch` | 409 | API trigger called on a journey whose trigger is not `api` | No |
| `run_not_cancellable` | 409 | Run already completed/exited/cancelled | No |
| `segment_in_use` | 409 | Segment referenced by an active journey trigger | No |
| `erasure_in_progress` | 409 | An erasure request for this user is pending/running | Yes, poll request |
| `erasure_not_pending` | 409 | Requested action invalid for the request's current state | No |
| `profile_merged` | Per-row CSV error | CSV/capture write referenced a merged-away identity | No |
| `profile_not_active` | Per-row CSV error | CSV/capture write referenced a non-active profile | No |
| `consent_required` | 422 / `send_ledger.status_reason` | No consent for channel × purpose | No |
| `recipient_suppressed` | 422 / `send_ledger.status_reason` | Recipient suppressed (API send) | No |
| `segment_not_static` | 422 | CSV members upload on a dynamic segment | No |
| `segment_not_dynamic` | 422 / 409 | Snapshot requested on a static segment (422); reconcile requested on a static segment (409) | No |
| `segment_frozen` | 409 | CSV/member mutation on an immutable snapshot target | No |
| `segment_not_ready` | 409 | Source segment's current rule version has no completed ready membership | No |
| `invalid_rule` | 422 | Segment rule IR failed validation | No |
| `invalid_journey` | 422 | Journey definition failed validation | No |
| `invalid_template` | 422 | Template syntax failed validation | No |
| `invalid_unsubscribe_token` | 400 | Unsubscribe token malformed/expired | No |
| `invalid_provider_payload` | 400 | Signature valid but provider body unparseable | No |
| `internal_error` | 500 | Unexpected server error | Yes, with backoff |
| `service_unavailable` | 503 | Readiness failed / backpressure / maintenance | Yes, after `Retry-After` |

`errors[].code` uses the same vocabulary as the catalogue plus the validation detail codes in §7.3 (rule) and §8.6 (journey). Import-specific error codes (`import_*`) are defined in `03-migration-and-import.md` §8.2 and §10.3 and extend this catalogue.

### 2.4 Per-record `202` errors[] shape for batch ingest

`POST /v1/batch` is always `202 Accepted` when the envelope is structurally valid (JSON object, `batch` is an array of 1–2,500 item objects, each item's `type` is one of the six allowed call types: `identify`, `track`, `page`, `screen`, `group`, `alias`). The body reports each record's outcome:

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "received": 4,
  "accepted": 2,
  "duplicates": 1,
  "rejected": 1,
  "errors": [
    {
      "index": 2,
      "messageId": "m-002",
      "field": "properties.price",
      "code": "schema_violation",
      "message": "expected type number, got string"
    },
    {
      "index": 3,
      "messageId": "m-003",
      "field": "messageId",
      "code": "duplicate_event",
      "message": "event already accepted within the dedupe window"
    }
  ]
}
```

| Field | Type | Meaning |
|---|---|---|
| `request_id` | string | Same as `X-Request-Id` |
| `received` | integer | Number of items in `batch` |
| `accepted` | integer | Items persisted as new events/profile updates |
| `duplicates` | integer | Items rejected as duplicates (`duplicate_event`) |
| `rejected` | integer | Items failing validation (`schema_violation`, `payload_too_large`, `missing_identity`, etc.) |
| `errors` | array | Error entries in ascending `index` order; `index` is 0-based into `batch`; `messageId` is the item's `messageId` (or `null` if absent); `field` is the offending field path; `code` is from §2.3; `message` is human-readable. A rejected item may carry several field-level entries at the same `index` with the same code (e.g. multiple `schema_violation` fields); `duplicate_event` is listed when reported (v1 may omit it); `identity_quarantined` is informational for an accepted item |

Invariant: `received == accepted + duplicates + rejected`. The response is produced only after the transaction commits; a batch is never acknowledged partially in a way that loses an accepted item (I1). If the transaction fails, the response is a `5xx` Problem Details and the client retries with the same `messageId`s; dedupe makes the retry safe.

**Negotiated v2 receipt (A01, batch only).** A client opts in per request by sending `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch`. Without that header the v1 receipt above is returned **unchanged** (no `receipt_version`, no `results[]`). With it, the HTTP `202` body keeps every v1 field (`request_id`, `received`, `accepted`, `duplicates`, `rejected`, `errors[]`) and adds exactly:

| Field | Type | Meaning |
|---|---|---|
| `receipt_version` | integer | Always numeric `2` in a negotiated response (never a string) |
| `results` | array | One entry per submitted item, in any order, addressed by `index` |

Each `results[]` entry is `{ "index": <0-based into batch>, "messageId": <the submitted item's original messageId, or null if the item had none>, "status": "accepted" \| "duplicate" \| "rejected", "code": <string \| null> }`. Status/code rules: `accepted` → `code: null`, except an identity-conflict-accepted item → `status: "accepted"` with `code: "identity_quarantined"` (a warning, never `rejected`); `duplicate` → `code: "duplicate_event"`; `rejected` → `code` is the §2.3 per-record code (`schema_violation`, `missing_identity`, `id_conflict`, …) and is never null. Within the dedupe window, replaying the same `messageId` with the **same canonical payload** is `duplicate`/`duplicate_event`, while the same `messageId` with a **changed canonical payload** (which excludes `messageId` itself and stripped classified PII fields, but includes identity values) is `rejected`/`id_conflict` in a negotiated v2 receipt; unnegotiated v1 batch and single ingest keep `duplicate_event`, and pre-migration rows with NULL fingerprints also conservatively report `duplicate_event`. No `event_id`, profile, or PII field is added. The canonical valid examples are `crates/contracts/fixtures/wire.json` → `receipts_v2.partial` (submitted ids: `receipts_v2.message_ids`), `receipts_v2.id_conflict`, and `receipts_v2.multi_field` (a single rejected item may have multiple field-level `errors[]` entries at its index with the same code).

A client may apply a `202` receipt **only** when it validates under one of these two shapes; otherwise it is a **malformed/ambiguous ACK: the client must not drop any row** — it keeps the whole batch (same `messageId`s, §1.6 budget), backs off, and surfaces a safe `invalid_response` error (code only, no envelope/PII).

- **Negotiated v2 receipt** (`receipt_version` and/or `results` present): `receipt_version` is numeric `2` (never a string); `received == accepted + duplicates + rejected == len(results)`; only `results[].index` values must be unique and must cover exactly `0..received−1`; every `results[].messageId` equals the submitted item's `messageId` at that index (or `null` only when that item had none); per-status counts equal the totals; and `errors[]` entries are consistent with `results[]`: each `errors[].index` is in range, each `errors[].messageId` matches the submitted `messageId` at that index, and the code set at each index agrees with its result status (`accepted` plain → no errors; `accepted` + `identity_quarantined` → only `identity_quarantined` warning entries; `duplicate` → `duplicate_event`; `rejected` → non-null rejection code with only matching-code entries). `errors[]` may repeat an index for distinct field-level entries of one rejection (same code, e.g. two `schema_violation` fields); unique rejected indexes count rejected items. Only one of `receipt_version`/`results` present, wrong version, missing/extra/duplicate result indexes, mismatched IDs, or contradictory codes/statuses are malformed.
- **v1 fallback** (`receipt_version` and `results` **both absent**): valid only when non-negative integer counts satisfy `received == submitted size == accepted + duplicates + rejected`, `errors[]` is an array with in-range indexes and non-empty codes, any `errors[].messageId` present matches the submitted id at that index, repeated error indexes carry one consistent code (same field-level rejection rule), unique rejected indexes equal `rejected`, `identity_quarantined` indexes do not exceed `accepted`, and `duplicate_event` indexes do not exceed `duplicates` (v1 may omit duplicate error entries). A v1-shaped response to a request that did **not** negotiate v2 is also applied under these rules. Invalid totals, out-of-range indexes, mismatched IDs, or contradictory codes are malformed.

The `receipts_v2.invalid_index` and `receipts_v2.invalid_id` fixtures are the canonical malformed v2 examples; `receipts.invalid_total` is the invalid v1 example, and `receipts.partial` is a valid v1 fallback example that omits duplicate error entries. Single ingest endpoints do not negotiate and remain v1 (§4.1).

---

## 3. Resource JSON object contracts

These are the canonical response shapes. Endpoint responses return these objects either directly or inside `{ "data": [...], "next_cursor": ... }`. `docs/specs/02-database-schema.sql` exists and is authoritative; every JSON field below matches its column name unless the field table marks it **derived** (computed by the API, not a column). §3.16 lists the full table/column mapping.

### 3.1 Profile

`identity.profiles` + `identity.identifiers` + `identity.pii_vault` (+ derived fields).

```json
{
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "anonymous_id": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "identifiers": [
    {
      "type": "anonymous_id",
      "value": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "created_at": "2026-12-20T08:59:00Z"
    },
    {
      "type": "external_id",
      "value": "u_123",
      "created_at": "2026-12-20T09:00:00Z"
    },
    {
      "type": "email",
      "value": "j***@example.com",
      "created_at": "2026-12-20T09:00:00Z"
    }
  ],
  "attributes": {
    "country": "TR",
    "city": "Istanbul",
    "language": "tr-TR",
    "timezone": "Europe/Istanbul",
    "plan": "pro",
    "signup_at": "2026-12-20T09:00:00Z",
    "cart_items": 2
  },
  "status": "active",
  "merged_into": null,
  "erased_at": null,
  "first_seen_at": "2026-12-20T08:59:00Z",
  "last_seen_at": "2026-12-28T09:59:59Z",
  "created_at": "2026-12-20T08:59:00Z",
  "updated_at": "2026-12-28T09:59:59Z",
  "event_count": 142,
  "suppressed": false,
  "suppression_reasons": [],
  "pii_unmasked": false
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `user_id` | string | `profiles.user_id` | Opaque canonical ID (`^usr_[0-9a-f]{32}$` by convention), stable across merges |
| `anonymous_id` | string \| null | **derived** from `identifiers` | Most recently seen `anonymous_id` identifier |
| `identifiers` | array | `identifiers` + `pii_vault` | `{type, value, created_at}`; `type` ∈ `email`, `phone`, `anonymous_id`, `external_id`, `device_id`. `external_id` is the client `userId`. `email`/`phone` are decrypted from the vault and masked unless `include_pii=true` (§6.1) |
| `attributes` | object | `profiles.attributes` | Non-PII traits; typed hot keys (`country`, `city`, `language`, `timezone`, `plan`, `signup_at`) plus custom attributes |
| `status` | enum | `profiles.status` | `active` \| `merged` \| `erased` |
| `merged_into` | string \| null | `profiles.merged_into` | Target `user_id` if merged |
| `erased_at` | string \| null | `profiles.erased_at` | Erased profiles are normally hard-deleted and return `410 user_erased`; retained for audit |
| `first_seen_at`, `last_seen_at`, `created_at`, `updated_at` | string | same columns | RFC 3339 UTC |
| `event_count` | integer | **derived** | Events within raw retention |
| `suppressed` | boolean | **derived** | True if any active `delivery.suppressions` row exists for the profile |
| `suppression_reasons` | array of string | **derived** | Values from `delivery.suppressions.reason`: `bounce`, `complaint`, `unsubscribe`, `manual`, `erasure`, `twilio_opt_out`, `invalid` |
| `pii_unmasked` | boolean | **derived** | `true` only when `include_pii=true` was honoured for an owner/admin caller |

**PII masking (default):** `email` → first character of the local part + `***@` + domain (`j***@example.com`); `phone` → first 3 and last 2 characters joined by `***` (`+90***67`). `include_pii=true` requires owner/admin role and scope `read`, records audit event `profile.pii.read_unmasked`, and returns `pii_unmasked: true` (see `04-security-and-reliability.md` §5.4).

Raw PII is never a column of `identity.profiles`: `pii_ref` points to `identity.pii_vault.key_id`; `email_hash`/`phone_hash` are keyed 32-byte HMACs. These are **not** returned by the API.

### 3.2 Event

`events.events` (partitioned by `occurred_at`).

```json
{
  "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "type": "product_viewed",
  "occurred_at": "2026-12-28T09:59:59Z",
  "received_at": "2026-12-28T10:00:00Z",
  "properties": {
    "sku": "SKU-1",
    "price": 19.99
  },
  "message_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "anonymous_id": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "source": "http"
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `event_id` | string | `events.event_id` | UUID v7 (client `messageId` when it is a valid UUID, otherwise server-generated) |
| `user_id` | string | `events.user_id` | Canonical profile id |
| `type` | string | `events.type` | snake_case, ≤ 100 chars |
| `occurred_at` | string | `events.occurred_at` | Event time from `timestamp` or `received_at` |
| `received_at` | string | `events.received_at` | Server receipt time |
| `properties` | object | `events.properties` | Sparse JSONB; PII-classified keys are stripped at ingest and written to `identity.pii_vault` |
| `message_id` | string \| null | `events.message_id` | Raw client `messageId` (≤ 100 chars) |
| `anonymous_id` | string \| null | `events.anonymous_id` | ≤ 255 chars |
| `source` | enum | `events.source` | `http` \| `batch` \| `sdk` \| `import` |

The ingest `context` object is accepted but not persisted on the event row (only identity/PII handling uses it, per `02-database-schema.sql` §4).

### 3.3 Segment

`segments.segment_defs` + derived fields from `segments.segment_runs`, `segments.segment_snapshots`.

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "name": "High-intent TR cart abandoners",
  "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
  "kind": "dynamic",
  "rule": {
    "type": "and",
    "children": [
      { "type": "attribute", "attribute": "country", "op": "eq", "value": "TR" },
      { "type": "event", "event": "cart_item_added", "window": "P7D", "op": "gte", "count": 2 },
      {
        "type": "not",
        "child": { "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 1 }
      }
    ]
  },
  "rule_version": 3,
  "mode": "incremental",
  "freshness_slo": "5s",
  "status": "active",
  "membership_origin": "dynamic",
  "membership_status": "ready",
  "captured_at": null,
  "membership_error": null,
  "member_count": 1240,
  "evaluated_at": "2026-12-28T10:00:00Z",
  "reconciled_at": "2026-12-28T09:00:00Z",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T10:00:00Z",
  "updated_at": "2026-12-28T09:00:12Z",
  "member_count_exact": true,
  "member_count_computed_at": "2026-12-28T10:00:00Z",
  "snapshot_of": null,
  "snapshot_rule_version": null,
  "last_run": {
    "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d1",
    "run_type": "reconcile",
    "status": "completed",
    "rule_version": 3,
    "users_evaluated": 1000000,
    "members_added": 12,
    "members_removed": 4,
    "member_count": 1240,
    "started_at": "2026-12-28T09:00:00Z",
    "completed_at": "2026-12-28T09:00:12Z",
    "error": null
  }
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `kind` | enum | `segment_defs.kind` | `dynamic` \| `static` |
| `rule` | object \| null | `segment_defs.rule` | Rule IR v1 (§7); `null` when `kind = "static"` |
| `rule_version` | integer | `segment_defs.rule_version` | Monotonic per segment; starts at 1; increments on every rule change |
| `mode` | enum | `segment_defs.mode` | `incremental` \| `reconcile` \| `static` |
| `freshness_slo` | string (duration) | `segment_defs.freshness_slo` | Postgres interval rendered as a duration string, default `"5s"`, allowed 1s–1h. Aggregate/absence worst case is `60s` per `00-SPEC-INDEX.md` §7 |
| `status` | enum | `segment_defs.status` | `active` \| `archived` (deleted segments are not returned) |
| `membership_origin` | enum | `segment_defs.membership_origin` | `dynamic` \| `list` \| `snapshot` — who owns membership |
| `membership_status` | enum | **derived** effective state | `pending` \| `ready` \| `failed`; computed from live/dead jobs and the latest authoritative terminal run, not orphan `running` rows. The API, snapshot guard and scheduled consumers share `segments.segment_effective_status(uuid)` |
| `captured_at` | string \| null | `segment_defs.captured_at` | RFC 3339 UTC completion time of a static snapshot/list capture; null while pending, failed, or unknown for migrated orphans |
| `membership_error` | string \| null | `segment_defs.capture_error` | Terminal capture/reconcile failure detail |
| `member_count` | integer | `segment_defs.member_count` | Materialized membership count (authoritative recount in the owning write transaction) |
| `evaluated_at` | string \| null | `segment_defs.evaluated_at` | Last incremental evaluation or capture |
| `reconciled_at` | string \| null | `segment_defs.reconciled_at` | Last completed reconcile |
| `created_by` | string \| null | `segment_defs.created_by` | Principal label |
| `created_at`, `updated_at` | string | columns | RFC 3339 UTC |
| `member_count_exact` | boolean | **derived** | True when `membership_status = ready`: materialized membership for the current rule version or capture is complete. It is not a promise of live freshness |
| `member_count_computed_at` | string | **derived** | Timestamp of the materialized count source |
| `snapshot_of` | string \| null | **derived** from `segment_snapshots.target_segment_id` | Source segment |
| `snapshot_rule_version` | integer \| null | **derived** from `segment_snapshots.rule_version` | Source rule version |
| `last_run` | object \| null | **derived** from `segments.segment_runs` | Columns: `run_id`, `run_type`, `status`, `rule_version`, `users_evaluated`, `members_added`, `members_removed`, `member_count`, `started_at`, `completed_at`, `error` |

### 3.4 SegmentMembership

`segments.segment_membership`.

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "rule_version": 3,
  "source": "evaluator",
  "matched_at": "2026-12-28T09:59:55Z",
  "evaluated_at": "2026-12-28T09:59:55Z"
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `source` | enum | `segment_membership.source` | `evaluator` \| `static_import` \| `snapshot` |
| `matched_at` | string | `segment_membership.matched_at` | When the user became a member |
| `evaluated_at` | string | `segment_membership.evaluated_at` | Last evaluation touch |

Only current members exist in this table (removal = `DELETE` row), so every listed membership is a member (there is no `in_segment` boolean).

### 3.5 Journey

`journeys.journey_defs` + latest `journeys.journey_revisions` (`definition` JSONB) + derived fields.

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "status": "active",
  "version": 2,
  "active_version": 2,
  "reentry_policy": "after_completion",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T11:00:00Z",
  "updated_at": "2026-12-28T09:00:00Z",
  "trigger": { "type": "segment_enter", "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7" },
  "entry_conditions": null,
  "exit_conditions": [
    { "type": "event", "event": "order_completed", "window": "P7D", "op": "gte", "count": 1 }
  ],
  "goals": [
    { "name": "purchase", "event": "order_completed", "window": "P7D" }
  ],
  "entry_node_id": "wait_1",
  "nodes": [],
  "edges": []
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `status` | enum | `journey_defs.status` | `draft` \| `active` \| `paused` \| `archived` |
| `version` | integer | latest `journey_revisions.version` | Latest revision (draft or active) |
| `active_version` | integer \| null | `journey_defs.active_version` | Version currently receiving new runs |
| `reentry_policy` | enum | `journey_defs.reentry_policy` | `never` \| `after_completion` \| `always` (§8.5) |
| `description`, `trigger`, `entry_conditions`, `exit_conditions`, `goals`, `entry_node_id`, `nodes`, `edges` | — | `journey_revisions.definition` (latest revision) | Definition schema in §8 |
| `created_by`, `created_at`, `updated_at` | — | `journey_defs` columns | RFC 3339 UTC |

There are no `activated_at`/`paused_at` columns; activation and pause are recorded in `app.audit_log` (`journey.activated`, `journey.paused`) and the revision status.

### 3.6 JourneyRun

`journeys.journey_runs` + derived fields.

```json
{
  "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "journey_version": 2,
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "entry_epoch": 1,
  "status": "waiting",
  "current_node_id": "wait_purchase",
  "context": {
    "split_email": "variant_a",
    "trigger_type": "segment_enter"
  },
  "started_at": "2026-12-28T09:00:00Z",
  "ended_at": null,
  "end_reason": null,
  "updated_at": "2026-12-28T09:00:05Z",
  "waiting_on": {
    "node_id": "wait_purchase",
    "wait_type": "event",
    "event_type": "order_completed",
    "due_at": "2026-12-30T09:00:05Z"
  },
  "goal_name": null
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `status` | enum | `journey_runs.status` | `running` \| `waiting` \| `completed` \| `exited` \| `cancelled` \| `failed` |
| `current_node_id` | string \| null | column | Node the run is at/waiting at |
| `context` | object | column | Run-scoped variables; includes `trigger_type`, `trigger_event_id` when applicable, AB variant keys, updated attributes |
| `started_at`, `ended_at`, `updated_at` | string \| null | columns | RFC 3339 UTC |
| `end_reason` | string \| null | column | e.g. `exit_condition`, `unsubscribed`, `suppressed`, `journey_paused`, `goal_reached`, `error` |
| `waiting_on` | object \| null | **derived** from `journey_waiters` | `{node_id, wait_type, event_type, due_at}` for the current waiting row |
| `goal_name` | string \| null | **derived** from `journey_goals` | Set when a goal was recorded |

### 3.7 SendLedgerRecord

`delivery.send_ledger`.

```json
{
  "message_id": "3f5c8e0a1b2d4c6e8f0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3e4f5a6",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "channel": "email",
  "origin": "journey",
  "idempotency_key": "journey:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9:send_email_control:2",
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
  "node_id": "send_email_control",
  "journey_version": 2,
  "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
  "recipient_hash": "9f2c7d1a3b5e7f9012a4c6e8b0d2f4a6c8e0b2d4f6a8c0e2b4d6f8a0c2e4b6d8",
  "provider": "ses",
  "provider_message_id": "0100018b-8f2c-4f1e-9c0a-EXAMPLE000001-000000",
  "status": "delivered",
  "status_reason": null,
  "attempts": 1,
  "scheduled_at": null,
  "sent_at": "2026-12-28T10:00:01Z",
  "accepted_at": "2026-12-28T10:00:01Z",
  "delivered_at": "2026-12-28T10:00:03Z",
  "opened_at": null,
  "clicked_at": null,
  "bounced_at": null,
  "failed_at": null,
  "suppressed_at": null,
  "reconciled_at": null,
  "metadata": {},
  "created_at": "2026-12-28T09:00:05Z",
  "updated_at": "2026-12-28T10:00:03Z"
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `message_id` | string | `send_ledger.message_id` | PK, 64 lowercase hex; deterministic (§9.1) |
| `idempotency_key` | string | `send_ledger.idempotency_key` | UNIQUE, 1–255 chars. Journey: `journey:<run_id>:<node_id>:<journey_version>`. API: `api:<K>` |
| `channel` | enum | column | `email` \| `sms` |
| `origin` | enum | column | `journey` \| `api` \| `test` |
| `recipient_hash` | string \| null | `recipient_hash` (bytea → 64 hex chars) | Keyed hash of the address; raw email/phone is never stored in the ledger |
| `provider` | enum | column | `ses` \| `twilio` (always set; derived from channel at creation) |
| `provider_message_id` | string \| null | column | SES `MessageId` / Twilio `MessageSid` |
| `status` | enum | column | `queued` \| `sending` \| `accepted` \| `delivered` \| `opened` \| `clicked` \| `bounced` \| `failed` \| `suppressed` \| `reconciled` |
| `status_reason` | string \| null | column | Machine-readable block/failure reason: `consent_required`, `suppressed`, `frequency_cap_global`, `frequency_cap_channel`, `quiet_hours`, `provider_rate_limited`, `provider_rejected`, `template_render_error`, `bounce`, `complaint`, `soft_bounce`, `undelivered`, `twilio_opt_out`, etc. |
| `attempts` | integer | column | Provider attempts |
| `scheduled_at` | string \| null | column | Set for quiet-hours hold/reschedule |
| `sent_at`, `accepted_at`, `delivered_at`, `opened_at`, `clicked_at`, `bounced_at`, `failed_at`, `suppressed_at`, `reconciled_at`, `created_at`, `updated_at` | string \| null | columns | RFC 3339 UTC |
| `metadata` | object | column | Additional non-PII context (e.g. `{"policy_reason":"quiet_hours"}`) |

Internal claim columns `lease_id` and `lease_until` are not exposed in API responses.

State machine (normative, matches the `02-database-schema.sql` column comment): `queued → sending | suppressed | failed`; `sending → accepted | failed | reconciled`; `accepted → delivered | bounced | failed`; `delivered → opened | bounced`; `opened → clicked`; `reconciled → accepted | delivered | bounced | failed` (late provider webhook only); any → `suppressed` before provider call. Once terminal (`failed`/`suppressed`/`bounced`), no re-send for that `message_id`; a new logical send needs a new `message_id`.

### 3.8 Template

`delivery.templates`.

```json
{
  "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
  "name": "Cart reminder A",
  "channel": "email",
  "version": 1,
  "status": "active",
  "subject": "You left items in your cart",
  "body": "<p>Hi {{ profile.attributes.country | default: 'there' }},</p><p>Your cart is waiting.</p>",
  "from_email": null,
  "from_name": null,
  "reply_to": null,
  "created_at": "2026-12-20T12:00:00Z",
  "updated_at": "2026-12-20T12:00:00Z"
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `channel` | enum | column | `email` \| `sms` |
| `version` | integer | column | Starts at 1 |
| `status` | enum | column | `draft` \| `active` \| `archived`; API-created templates are `active` |
| `subject` | string \| null | column | Required for `email` (1–500 chars); `null` for `sms` (CHECK `subject IS NULL OR channel = 'email'`) |
| `body` | string | column | Required. Email: HTML body. SMS: text, ≤ 1,600 chars |
| `from_email`, `from_name`, `reply_to` | string \| null | columns | Optional email overrides |
| `created_at`, `updated_at` | string | columns | RFC 3339 UTC |

### 3.9 Destination

`delivery.destinations`.

```json
{
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "name": "Ops webhook",
  "type": "webhook",
  "status": "active",
  "endpoint_url": "https://hooks.example.com/openengage",
  "event_types": [
    "journey.entered",
    "journey.completed",
    "message.delivered"
  ],
  "concurrency_limit": 5,
  "timeout_ms": 5000,
  "max_attempts": 8,
  "signing_secret_prefix": "whsec_5b9e",
  "signing_secret_rotated_at": null,
  "last_tested_at": null,
  "last_test_status": null,
  "created_at": "2026-12-20T12:30:00Z",
  "updated_at": "2026-12-28T10:00:03Z"
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `type` | enum | column | `webhook` only in v0.1 |
| `status` | enum | column | `active` \| `disabled` |
| `endpoint_url` | string | column | HTTPS URL (SSRF-validated; §10.1.1) |
| `event_types` | array of string | column | Subset of the nine catalogue types; **empty array = all nine** |
| `concurrency_limit` | integer | column | 1–100, default 5 |
| `timeout_ms` | integer | column | 100–60,000, default 5,000 |
| `max_attempts` | integer | column | 1–50, default 8 |
| `signing_secret_prefix` | string | **derived** | First 10 characters of the secret (never the secret) |
| `signing_secret_rotated_at` | string \| null | column | RFC 3339 UTC |
| `last_tested_at`, `last_test_status` | string \| null | columns | Last test result |
| `created_at`, `updated_at` | string | columns | RFC 3339 UTC |

`signing_secret` (full value) is returned **only** in the `201` response to `POST /v1/destinations` and in a `PATCH` response that rotates it.

### 3.10 ErasureRequest

`identity.deletion_requests` + `identity.deletion_request_steps`.

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "related_user_ids": [],
  "status": "completed",
  "reason": "user_request",
  "requested_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "requested_at": "2026-12-28T10:00:00Z",
  "started_at": "2026-12-28T10:00:01Z",
  "key_destroyed_at": "2026-12-28T10:00:02Z",
  "completed_at": "2026-12-28T10:00:09Z",
  "canary_result": {
    "profile_absent": true,
    "events_count": 0,
    "pii_unreadable": true,
    "sends_blocked": true
  },
  "audit_bundle": null,
  "error": null,
  "updated_at": "2026-12-28T10:00:09Z",
  "steps": [
    { "step_name": "block_sends", "step_order": 1, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:01Z", "completed_at": "2026-12-28T10:00:01Z", "updated_at": "2026-12-28T10:00:01Z" },
    { "step_name": "destroy_dek", "step_order": 2, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:01Z", "completed_at": "2026-12-28T10:00:02Z", "updated_at": "2026-12-28T10:00:02Z" },
    { "step_name": "delete_identity_rows", "step_order": 3, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:02Z", "completed_at": "2026-12-28T10:00:03Z", "updated_at": "2026-12-28T10:00:03Z" },
    { "step_name": "delete_events", "step_order": 4, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:03Z", "completed_at": "2026-12-28T10:00:04Z", "updated_at": "2026-12-28T10:00:04Z" },
    { "step_name": "delete_delivery_rows", "step_order": 5, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:04Z", "completed_at": "2026-12-28T10:00:05Z", "updated_at": "2026-12-28T10:00:05Z" },
    { "step_name": "delete_analytics_rows", "step_order": 6, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:05Z", "completed_at": "2026-12-28T10:00:06Z", "updated_at": "2026-12-28T10:00:06Z" },
    { "step_name": "destination_delete", "step_order": 7, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:06Z", "completed_at": "2026-12-28T10:00:07Z", "updated_at": "2026-12-28T10:00:07Z" },
    { "step_name": "canary_reads", "step_order": 8, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:07Z", "completed_at": "2026-12-28T10:00:08Z", "updated_at": "2026-12-28T10:00:08Z" },
    { "step_name": "audit_bundle", "step_order": 9, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:08Z", "completed_at": "2026-12-28T10:00:09Z", "updated_at": "2026-12-28T10:00:09Z" }
  ]
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `status` | enum | `deletion_requests.status` | `pending` \| `in_progress` \| `completed` \| `failed` \| `cancelled` |
| `reason` | enum | `deletion_requests.reason` | `user_request` \| `legal` \| `admin` |
| `related_user_ids` | array of string | column | Merge-group user ids covered by the saga |
| `requested_by`, `requested_at`, `started_at`, `key_destroyed_at`, `completed_at`, `updated_at` | string | columns | RFC 3339 UTC |
| `canary_result`, `audit_bundle` | object \| null | columns | Written at `canary_reads` and `audit_bundle` |
| `error` | string \| null | column | Failure detail |
| `steps` | array | `deletion_request_steps` | `step_name` ∈ `block_sends`, `destroy_dek`, `delete_identity_rows`, `delete_events`, `delete_delivery_rows`, `delete_analytics_rows`, `destination_delete`, `canary_reads`, `audit_bundle`; `status` ∈ `pending`, `in_progress`, `completed`, `failed`, `skipped`; plus `step_order`, `attempts`, `result`, `error`, `started_at`, `completed_at`, `updated_at` |

Targets: key destroyed ≤ 60 s, hot tables ≤ 5 min, full saga ≤ 24 h.

### 3.11 AuditLogEntry

`app.audit_log` (append-only hash chain).

```json
{
  "entry_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d0",
  "seq": 1024,
  "event_type": "segment.updated",
  "actor_type": "api_key",
  "actor_id": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "subject_type": "segment",
  "subject_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "payload": { "rule_version": 3, "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5" },
  "prev_hash": "b3b9c4f0e1a2d3c4b5a69788796a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d0e9f8a",
  "entry_hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "created_at": "2026-12-28T09:00:00Z"
}
```

| Field | Type | Source | Notes |
|---|---|---|---|
| `entry_id` | string | `audit_log.entry_id` | UUID v7 |
| `seq` | integer | `audit_log.seq` | Monotonic |
| `event_type` | string | `audit_log.event_type` | e.g. `segment.updated` |
| `actor_type` | enum | `audit_log.actor_type` | `user` \| `api_key` \| `system` |
| `actor_id` | string \| null | `audit_log.actor_id` | Principal id |
| `subject_type`, `subject_id` | string \| null | same columns | Affected resource |
| `payload` | object | `audit_log.payload` | Non-PII details |
| `prev_hash`, `entry_hash` | string | same columns | SHA-256 chain |
| `created_at` | string | `audit_log.created_at` | RFC 3339 UTC |

### 3.12 LimitsResponse

`GET /v1/limits` requires scope `read` and returns the live limits registry (mirrors §14.4):

```json
{
  "registry_version": "2026-12-28",
  "ingest": {
    "max_request_bytes": 32768,
    "max_batch_request_bytes": 512000,
    "max_event_bytes": 32768,
    "max_batch_events": 2500,
    "max_message_id_length": 100,
    "max_identity_length": 256,
    "max_event_type_length": 100,
    "dedupe_window_seconds": 86400,
    "events_per_second": 5000,
    "events_per_minute": 300000,
    "events_per_hour": 3600000,
    "single_requests_per_minute": 1200,
    "batch_requests_per_minute": 120
  },
  "api": {
    "requests_per_minute": 600
  },
  "admin": {
    "max_json_body_bytes": 1048576,
    "max_journey_body_bytes": 262144,
    "static_members_csv_bytes": 5242880,
    "static_members_max_rows": 100000,
    "page_default": 50,
    "page_max": 200
  },
  "retention": {
    "raw_events_days": 30,
    "raw_events_min_days": 7,
    "raw_events_max_days": 90,
    "provider_events_days": 30,
    "closed_runs_days": 90,
    "dlq_days": 14,
    "export_files_days": 7
  },
  "webhooks": {
    "max_destinations": 50,
    "timeout_ms": 5000,
    "timeout_max_ms": 30000,
    "max_attempts": 8,
    "default_max_concurrency": 5,
    "retry_backoff_seconds": [5, 30, 120, 600, 3600, 21600, 86400]
  },
  "rules": {
    "max_depth": 8,
    "max_nodes": 100,
    "max_children_per_group": 20,
    "max_event_predicates": 20,
    "max_attribute_predicates": 50,
    "max_in_values": 100,
    "max_window_days": 90
  },
  "journeys": {
    "min_ab_variants": 2,
    "max_ab_variants": 4,
    "max_nodes": 50,
    "max_edges": 100
  },
  "entities": {
    "max_segments": 1000,
    "max_journeys": 500,
    "max_templates": 1000,
    "max_destinations": 50
  },
  "quotas": {
    "monthly_events": 3000000000
  }
}
```

| Field | Type | Notes |
|---|---|---|
| `registry_version` | string | Date of the checked-in registry (`crates/contracts/limits.json`) |
| `ingest`, `api`, `admin`, `retention`, `webhooks`, `rules`, `journeys`, `entities`, `quotas` | objects | Effective values after single-instance overrides; exact keys mapped in §14.4 |

### 3.13 UsageResponse

`GET /v1/usage` (instance-wide, current UTC calendar month):

```json
{
  "period_start": "2026-12-01T00:00:00Z",
  "period_end": "2027-01-01T00:00:00Z",
  "as_of": "2026-12-28T10:00:00Z",
  "events_ingested": 1180000,
  "events_duplicate": 20000,
  "events_rejected": 3456,
  "events_quarantined": 12,
  "api_requests": 45210,
  "messages_queued": { "email": 12000, "sms": 3400 },
  "messages_sent": { "email": 11800, "sms": 3350 },
  "messages_delivered": { "email": 11500, "sms": 3200 },
  "messages_suppressed": { "email": 210, "sms": 15 },
  "messages_failed": { "email": 30, "sms": 35 },
  "segments": { "count": 42, "memberships": 984321 },
  "journeys": { "count": 8, "active_runs": 1200 },
  "profiles": { "count": 250000 },
  "monthly_event_quota": 3000000000,
  "monthly_event_quota_remaining": 2998820000,
  "storage": { "events_bytes": 1234567890, "exports_bytes": 123456 },
  "api_keys_expiring_soon": []
}
```

`api_keys_expiring_soon` lists `{ "api_key_id", "name", "key_prefix", "expires_at" }` for keys expiring within 14 days (no secrets).

### 3.14 ErrorResponse

See §2.1. The canonical shape is the Problem Details object with `type`, `title`, `status`, `detail`, `instance`, `code`, `request_id`, `errors[]`.

### 3.15 Additional objects used by endpoint responses

**ConsentRecord** (`identity.consents`):

```json
{
  "consent_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d3",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "channel": "email",
  "purpose": "marketing",
  "status": "granted",
  "source": "api",
  "occurred_at": "2026-12-28T09:30:00Z",
  "recorded_at": "2026-12-28T09:30:00Z"
}
```

Columns: `consent_id`, `user_id`, `channel` (`email` \| `sms` \| `webhook`), `purpose` (snake_case, 1–100 chars), `status` (`granted` \| `denied` \| `revoked`), `source` (`api` \| `import` \| `webhook` \| `system`, default `api`), `occurred_at`, `recorded_at`. `actor` and `evidence` are stored in the table and are not returned.

**MergeResult** (`POST /v1/profiles/merge`; mirrors `identity.merge_log` for `action = "merge"`):

```json
{
  "dry_run": false,
  "merge_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cd",
  "action": "merge",
  "status": "applied",
  "trigger_type": "merge_api",
  "source_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6",
  "target_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:10:00Z",
  "moved": {
    "events": 120,
    "identifiers": 2,
    "consents": 1,
    "memberships": 3,
    "open_runs": 1
  },
  "conflicts": []
}
```

`target_user_id` is the surviving profile; `source_user_id` is merged into it (`profiles.merged_into = target_user_id`).

**ExportInfo** (`analytics.export_jobs`):

```json
{
  "export_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "kind": "dsar_access",
  "status": "completed",
  "params": { "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "format": "json" },
  "row_count": 142,
  "file_bytes": 48213,
  "content_type": "application/json",
  "download_url": "/v1/exports/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:20:00Z",
  "started_at": "2026-12-28T10:20:00Z",
  "completed_at": "2026-12-28T10:20:02Z",
  "expires_at": "2027-01-04T10:20:02Z",
  "error": null
}
```

Columns: `export_id`, `kind` (`segment_members` \| `events` \| `profile` \| `dsar_access` \| `audit_log`), `status` (`pending` \| `running` \| `completed` \| `failed` \| `cancelled`), `params`, `row_count`, `file_bytes`, `content_type`, `created_by`, `created_at`, `started_at`, `completed_at`, `expires_at`, `error`. `download_url` is derived from `export_id`; `file_path` is internal and never returned.

**OutboundDelivery** (`delivery.outbound_webhook_events`):

```json
{
  "webhook_event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cf",
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "event_type": "journey.completed",
  "subject_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "dedupe_key": "journey.completed:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
  "status": "pending",
  "attempts": 0,
  "due_at": "2026-12-28T10:00:05Z",
  "last_status_code": null,
  "last_error": null,
  "delivered_at": null,
  "dead_lettered_at": null,
  "replay_of": null,
  "created_at": "2026-12-28T10:00:00Z",
  "updated_at": "2026-12-28T10:00:00Z",
  "payload": {
    "event_id": "evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "type": "journey.completed",
    "occurred_at": "2026-12-28T10:00:00Z",
    "data": {
      "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
      "version": 2,
      "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "outcome": "completed",
      "completed_at": "2026-12-28T10:00:00Z"
    }
  }
}
```

Columns: `webhook_event_id`, `destination_id`, `event_type`, `subject_id`, `dedupe_key`, `payload`, `status` (`pending` \| `delivering` \| `delivered` \| `failed` \| `dead` \| `cancelled`), `attempts`, `due_at`, `last_status_code`, `last_error`, `delivered_at`, `dead_lettered_at`, `replay_of`, `created_at`, `updated_at`.

**RetentionPurgeResult** (matches the shape used by `04-security-and-reliability.md` §5.5):

```json
{
  "dry_run": true,
  "at": "2026-12-28T03:15:00Z",
  "retention_days": {
    "events": 30,
    "ingest_dedupe": 1,
    "provider_events": 30,
    "journey_closed_runs": 90,
    "jobs_done": 7,
    "jobs_dead": 14,
    "send_ledger": 365,
    "audit_log": 365,
    "analytics_rollups": 180,
    "export_files": 7,
    "deletion_requests": 365
  },
  "candidates": {
    "events_partitions": ["events_p20261101"],
    "events_rows": 86400000,
    "ingest_dedupe_rows": 123456,
    "provider_events_rows": 4567,
    "journey_runs_rows": 8910,
    "jobs_done_rows": 1200,
    "jobs_dead_rows": 12,
    "analytics_rollups_rows": 34567,
    "export_files": 3
  },
  "executed": false
}
```

### 3.16 Mapping to `02-database-schema.sql`

| API object | Table(s) | Columns used |
|---|---|---|
| Profile | `identity.profiles`, `identity.identifiers`, `identity.pii_vault` | `profiles.user_id, attributes, status, merged_into, erased_at, first_seen_at, last_seen_at, created_at, updated_at`; `identifiers.identifier_type, value, user_id, created_at, expires_at`; `pii_vault.key_id, ciphertext` (decrypted) |
| Event | `events.events` | `occurred_at, event_id, user_id, type, received_at, properties, message_id, anonymous_id, source` |
| Segment | `segments.segment_defs`, `segments.segment_runs`, `segments.segment_snapshots` | `segment_defs.segment_id, name, description, kind, rule, rule_version, mode, freshness_slo, status, member_count, evaluated_at, reconciled_at, created_by, created_at, updated_at`; `segment_runs` for `last_run`; `segment_snapshots` for `snapshot_of`/`snapshot_rule_version` |
| SegmentMembership | `segments.segment_membership` | `segment_id, user_id, rule_version, source, matched_at, evaluated_at` |
| Journey | `journeys.journey_defs`, `journeys.journey_revisions` | `journey_defs.journey_id, name, status, active_version, reentry_policy, created_by, created_at, updated_at`; `journey_revisions.version, definition, status, validation_errors, validated_at` |
| JourneyRun | `journeys.journey_runs`, `journeys.journey_waiters`, `journeys.journey_goals` | `journey_runs.run_id, journey_id, journey_version, user_id, entry_epoch, status, current_node_id, context, started_at, ended_at, end_reason, updated_at`; waiters/goals for derived `waiting_on`/`goal_name` |
| SendLedgerRecord | `delivery.send_ledger` | All columns except `lease_id`, `lease_until` |
| Template | `delivery.templates` | `template_id, name, channel, version, status, subject, body, from_email, from_name, reply_to, created_at, updated_at` |
| Destination | `delivery.destinations` | `destination_id, name, type, status, endpoint_url, event_types, concurrency_limit, timeout_ms, max_attempts, signing_secret_ciphertext` (decrypted for prefix), `signing_secret_rotated_at, last_tested_at, last_test_status, created_at, updated_at` |
| ErasureRequest | `identity.deletion_requests`, `identity.deletion_request_steps` | All columns; steps ordered by `step_order` |
| AuditLogEntry | `app.audit_log` | `entry_id, seq, event_type, actor_type, actor_id, subject_type, subject_id, payload, prev_hash, entry_hash, created_at` |
| LimitsResponse | `crates/contracts/limits.json` (served statically; overrides in `app.limits.limit_key/limit_value`) | Registry entries |
| UsageResponse | `app.usage_counters` | Aggregated by `counter_key` / `bucket_kind` / `bucket_start`; `api_keys_expiring_soon` from `app.api_keys.expires_at` |
| ConsentRecord | `identity.consents` | `consent_id, user_id, channel, purpose, status, source, occurred_at, recorded_at` (`actor`, `evidence` stored, not returned) |
| MergeResult | `identity.merge_log` | `merge_id, action, status, trigger_type, source_user_id, target_user_id, created_by, created_at`; `moved` is computed |
| ExportInfo | `analytics.export_jobs` | `export_id, kind, status, params, row_count, file_bytes, content_type, created_by, created_at, started_at, completed_at, expires_at, error` |
| OutboundDelivery | `delivery.outbound_webhook_events` | All columns |
| RetentionPurgeResult | computed from `events`, `delivery`, `journeys`, `analytics` | Counts only |

**Table mapping for idempotency and imports:** `app.idempotency_keys` (added to `02-database-schema.sql`; see §1.6 and §17) stores `Idempotency-Key` replay entries for admin writes: `key, method, path, request_hash, status_code, response_body, created_at, expires_at`; `PRIMARY KEY (key)`; `idempotency_keys_expiry_idx (expires_at)` for cleanup. Import endpoints map to `app.import_jobs`, `app.import_files`, `app.import_errors` (DDL in `02-database-schema.sql`; fields in `03-migration-and-import.md` §7.1). All tables referenced by this spec exist in `02-database-schema.sql` (including `events.event_quarantine` §4.10, `events.event_schemas`, and `identity.key_destruction_ledger` §11.4).

---


## 4. Ingest API (Segment-compatible wire shape)

All seven ingest endpoints are `POST`, authenticate with `ingest:write`, accept `application/json` only, use **camelCase** field names, and write in **one transaction** (with micro-batching, §4.1). They are the only endpoints that accept `X-Write-Key`.

### 4.1 Shared envelope and transaction semantics

**Common fields (all ingest payloads)**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `userId` | string | Conditional | — | At least one of `userId`/`anonymousId` is required; max 256 chars |
| `anonymousId` | string | Conditional | — | At least one of `userId`/`anonymousId` is required; max 256 chars |
| `messageId` | string | No | server UUID v7 | Max 100 chars; dedupe key for `(event_id)`; if omitted, no dedupe is possible |
| `timestamp` | string | No | `received_at` | RFC 3339 / ISO 8601; must be ≤ now + 300 s and within raw retention (§1.10) |
| `context` | object | No | `{}` | Accepted for Segment compatibility; used only for PII/identity handling, **not** persisted on the event row (schema `events.events` has no `context` column); nesting depth ≤ 32 |
| `integrations` | object | No | `{}` | Accepted and ignored in v0.1 (no per-integration routing) |
| — | — | — | — | `channel` is accepted and ignored; the stored `events.events.source` is `http` for single endpoints and `batch` for batch items (`sdk`/`import` are reserved for SDK/import writers) |

**Endpoint-specific fields**

| Endpoint | Required extra fields | Stored as |
|---|---|---|
| `POST /v1/identify` | none (at least one identity field) | Profile upsert + traits + identifier link (no `events` row) |
| `POST /v1/track` | `event` (string, `^[a-z][a-z0-9_]{0,99}$`) | Event with `type = event`; `properties` stored |
| `POST /v1/page` | none | Event with `type = "page"`; optional `name` copied to `properties.name`; `properties` stored |
| `POST /v1/screen` | none | Event with `type = "screen"`; optional `name` copied to `properties.name`; `properties` stored |
| `POST /v1/group` | `groupId` (string, max 256) | Event with `type = "group"`; `properties.group_id = groupId`, `properties.traits = traits`; no group model |
| `POST /v1/alias` | `userId`, `previousId` (string, max 256) | Identity link `previousId → userId` per identity rules (no event row) |
| `POST /v1/batch` | `batch` (array, 1–2,500 items) | Each item processed with its `type` |

**Trusted financial sources (A02, opt-in).** `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` is a comma-separated allowlist of backend API key **UUID identifiers** (`Principal.api_key_id`), never secret keys. Unset preserves legacy acceptance. Configured empty or malformed fails closed for financial events (non-financial traffic is unaffected). When configured, `track` events `order_completed` and `order_refunded` from a non-allowlisted authenticated key are rejected before ingestion with `403 financial_source_untrusted` on single endpoints and on the whole batch (v1 and negotiated v2, no partial writes). The authenticated `api_key_id` after the existing `ingest:write` check is the only trust input; payload `context`, `source`, or client-declared flags never grant trust. Backend financial requests must be sent separately from client batches; this source check does not validate catalog property schemas.

**Micro-batching (mandatory).** Concurrent ingest requests are grouped by the ingest writer into one database transaction of **at least 50 events** and at most **500 events** (or a 5 ms wait, whichever comes first). Each transaction performs, in order: validate → `events.ingest_dedupe` insert `ON CONFLICT DO NOTHING` → `events.events` insert → `segments.segment_dirty_users` upsert → journey signal/outbox rows. A response is written only after the transaction commits (`synchronous_commit = on`). This is required by the ingest ack targets (p95 ≤150 ms, p99 ≤300 ms) and the commit-rate analysis in `FINAL-ACTION-PLAN.md` §1.4 D13.

**Anonymous-to-known behaviour**

| Situation | Behaviour |
|---|---|
| First call with only `anonymousId` | Create profile (`user_id = usr_…`), add identifier `(anonymous_id, value)`; resources created for the event |
| `identify` with `anonymousId` + `userId`, and `userId` identifier does not exist | Attach identifier `(external_id, value)` to the existing anonymous profile; canonical `user_id` stays the same; return that `user_id` |
| `identify` with `anonymousId` + `userId`, and `userId` already belongs to profile A | Deterministic merge of the anonymous profile B into A (A survives; `identity.merge_log` records before/after; events of B become visible under A). Return A's `user_id` |
| `identify` where `anonymousId` and `userId` already resolve to the same profile | No-op; `200` with `duplicate: false` and the existing `user_id` |
| Any identifier (`email`, `phone`, `external_id`) is already attached to a different profile | **No auto-merge.** A quarantine row is written to `identity.merge_log` (`action = 'quarantine'`, `status = 'open'`), the event/profile update is applied only to the profile resolved by the event's own `userId`/`anonymousId`, and the response has `"quarantined": true`. Resolution is audited via `POST /v1/profiles/merge` (dry-run supported) |
| Unknown `anonymousId` association age | `anonymous_id` associations expire after 30 days of inactivity (worker cleanup) so a recycled anonymous id does not link forever |
| Identifier of an erased profile | A new profile and new DEK are created, and the retained `reason = 'erasure'` suppression blocks all sends (`04-security-and-reliability.md` §5.3). Ingest never re-opens the erased profile |

**Ingest ack body (single endpoints)** — `200 OK`:

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "message_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

**Strict schema violation on a single endpoint** (only when the instance has opted in to a strict schema for this event type, §4.10) — `202 Accepted`:

```json
{
  "accepted": false,
  "duplicate": false,
  "quarantined": true,
  "event_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "message_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z",
  "errors": [
    {
      "field": "properties.price",
      "code": "schema_violation",
      "message": "expected type number, got string"
    }
  ]
}
```

A rejected single record reports `user_id` as an empty string because no identity is resolved. It reserves no accepted deduplication key. A corrected record can reuse the same `messageId` once. Deduplication of already accepted messages and identity-conflict quarantine are unchanged. Earlier reservations are not released. Repeated invalid submissions may create multiple quarantine rows within retention. Single ingest never negotiates receipt v2: replaying an accepted `messageId` with changed canonical content still returns `409 duplicate_event` (not `id_conflict`), and pre-migration rows with NULL fingerprints also keep `duplicate_event`.

**Common status codes (all single ingest endpoints)**

| Status | Code | When |
|---|---|---|
| 200 | — | Accepted new event/profile update, or duplicate is not applicable |
| 202 | `schema_violation` | Strict event schema violation; record quarantined |
| 400 | `invalid_json`, `missing_identity`, `invalid_payload` | Malformed envelope |
| 401 | `missing_credentials`, `invalid_api_key` | Auth |
| 403 | `insufficient_scope` | Missing `ingest:write` |

| 409 | `duplicate_event` | Same `messageId`/`event_id` within the dedupe window |
| 413 | `payload_too_large` | Body > 32,768 bytes |
| 415 | `unsupported_media_type` | Not JSON |
| 422 | `invalid_payload`, `invalid_timestamp`, `event_out_of_retention` | Semantic validation (JSON depth > 32 → `invalid_payload` with `errors[].code = "max_depth_exceeded"`) |
| 429 | `rate_limited`, `quota_exceeded` | Request rate or event quota |
| 500 / 503 | `internal_error` / `service_unavailable` | Server error or backpressure |

---

#### 4.2 `POST /v1/identify`

| Property | Value |
|---|---|
| Purpose | Create/update a profile: record traits, link identifiers, merge anonymous history into a known user |
| Auth scope | `ingest:write` |
| Idempotency | `messageId` → `(event_id)`; duplicate within 24 h → `409 duplicate_event` |
| Rate limit | 1,200 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h |
| Request size | ≤ 32,768 bytes |
| Side effects | Upsert `identity.profiles`, update `identity.identifiers`, encrypt PII fields in `identity.pii_vault`, append `identity.merge_log` if merged, mark dirty user in `segments.segment_dirty_users`, append audit-free state (ingest is not audit-logged) |

**Request body** (fields beyond common envelope):

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `traits` | object | No | `{}` | Merged into profile attributes; max 500 keys; PII-flagged keys (`email`, `phone`) become identifiers of type `email`/`phone`; typed hot keys: `country`, `city`, `language`, `timezone`, `plan`, `signup_at` |

**Responses:** `200` ingest ack; `202` strict schema violation; errors per §4.1. `identity.merge_log` records the merge with `trigger_type: "identify"` (or `"alias"`).

```bash
curl -sS -X POST http://localhost:8080/v1/identify \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "u_123",
    "anonymousId": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "messageId": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
    "timestamp": "2026-12-28T09:59:59Z",
    "traits": {
      "email": "jane@example.com",
      "country": "TR",
      "plan": "pro",
      "cart_items": 2
    },
    "context": { "library": { "name": "openengage-web-js", "version": "0.1.0" } }
  }'
```

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "message_id": "022bb90c-bbac-11e4-8dfc-aa07a5b093db",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

---

#### 4.3 `POST /v1/track`

| Property | Value |
|---|---|
| Purpose | Record a user action as an event |
| Auth scope | `ingest:write` |
| Idempotency | `messageId` → `(event_id)`; duplicate → `409 duplicate_event` |
| Rate limit | 1,200 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h |
| Request size | ≤ 32,768 bytes |
| Side effects | Insert into `events.events`, mark dirty user, enqueue journey signals for matching `event` triggers and `wait_until_event` nodes |

**Request body** (fields beyond common envelope):

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `event` | string | **Yes** | — | `^[a-z][a-z0-9_]{0,99}$` (snake_case, ≤ 100 chars); stored as Event `type` |
| `properties` | object | No | `{}` | Permissive by default (stored verbatim); max 500 keys; strict-schema opt-in may return `202` with `errors[]` |

**Responses:** `200` ingest ack; `202` strict schema violation; `403 financial_source_untrusted` when source allowlisting is configured and the key is not trusted for `order_completed`/`order_refunded`; errors per §4.1.

```bash
curl -sS -X POST http://localhost:8080/v1/track \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "u_123",
    "event": "cart_item_added",
    "messageId": "m-0001",
    "timestamp": "2026-12-28T09:59:58Z",
    "properties": { "sku": "SKU-1", "price": 19.99, "quantity": 2 }
  }'
```

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "message_id": "m-0001",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

---

#### 4.4 `POST /v1/page`

| Property | Value |
|---|---|
| Purpose | Record a page view as a plain event (`type = "page"`); no semantic processing in v0.1 |
| Auth scope | `ingest:write` |
| Idempotency | `messageId`; duplicate → `409 duplicate_event` |
| Rate limit | 1,200 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h |
| Request size | ≤ 32,768 bytes |
| Side effects | Insert event type `page`, mark dirty user, journey signals |

**Request body** (fields beyond common envelope):

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `name` | string | No | — | Max 256 chars; copied into `properties.name` |
| `properties` | object | No | `{}` | Stored verbatim (e.g. `url`, `referrer`, `title`, `path`) |

**Responses:** `200` ingest ack; `202` strict schema violation; errors per §4.1.

```bash
curl -sS -X POST http://localhost:8080/v1/page \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "anonymousId": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "name": "Product detail",
    "messageId": "m-0002",
    "properties": { "path": "/p/SKU-1", "title": "Product", "referrer": "https://example.com/" }
  }'
```

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "message_id": "m-0002",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

---

#### 4.5 `POST /v1/screen`

| Property | Value |
|---|---|
| Purpose | Record a screen view as a plain event (`type = "screen"`); no semantic processing in v0.1 |
| Auth scope | `ingest:write` |
| Idempotency | `messageId`; duplicate → `409 duplicate_event` |
| Rate limit | 1,200 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h |
| Request size | ≤ 32,768 bytes |
| Side effects | Insert event type `screen`, mark dirty user, journey signals |

**Request body** (fields beyond common envelope):

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `name` | string | No | — | Max 256 chars; copied into `properties.name` |
| `properties` | object | No | `{}` | Stored verbatim |

**Responses:** `200` ingest ack; `202` strict schema violation; errors per §4.1.

```bash
curl -sS -X POST http://localhost:8080/v1/screen \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "anonymousId": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "name": "Home",
    "messageId": "m-0003",
    "properties": { "variation": "blue signup button" }
  }'
```

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "message_id": "m-0003",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

---

#### 4.6 `POST /v1/group`

| Property | Value |
|---|---|
| Purpose | Accept a Segment `group` call and store it as a plain event (`type = "group"`); **no group/account model** in v0.1 (`OUT_OF_SCOPE_V1`: B2B objects/relationships) |
| Auth scope | `ingest:write` |
| Idempotency | `messageId`; duplicate → `409 duplicate_event` |
| Rate limit | 1,200 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h |
| Request size | ≤ 32,768 bytes |
| Side effects | Insert event type `group`, mark dirty user, journey signals |

**Request body** (fields beyond common envelope):

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `groupId` | string | **Yes** | — | Max 256 chars; stored as `properties.group_id` |
| `traits` | object | No | `{}` | Stored as `properties.traits` |

**Responses:** `200` ingest ack; `202` strict schema violation; errors per §4.1.

```bash
curl -sS -X POST http://localhost:8080/v1/group \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "u_123",
    "groupId": "0e8c78ea9d97a7b8185e8632",
    "messageId": "m-0004",
    "traits": { "name": "Initech", "plan": "enterprise" }
  }'
```

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "message_id": "m-0004",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

---

#### 4.7 `POST /v1/alias`

| Property | Value |
|---|---|
| Purpose | Record an identity link from `previousId` to `userId`; the link is subject to deterministic merge/quarantine rules (§4.1) |
| Auth scope | `ingest:write` |
| Idempotency | `messageId`; duplicate → `409 duplicate_event` |
| Rate limit | 1,200 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h |
| Request size | ≤ 32,768 bytes |
| Side effects | Insert/update `identity.identifiers`, append `identity.merge_log` when a deterministic merge occurs, mark dirty user; no `events` row |

**Request body** (fields beyond common envelope):

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `userId` | string | **Yes** | — | Target canonical identity identifier; ≤ 256 chars |
| `previousId` | string | **Yes** | — | Prior identifier (anonymous id or old user id); ≤ 256 chars |
| `anonymousId` | string | No | — | Optional anonymous identifier present in the payload |

**Responses:** `200` ingest ack; `202` strict schema violation; `409 merge_conflict` is **not** returned — conflicts are quarantined (`quarantined: true`); errors per §4.1.

```bash
curl -sS -X POST http://localhost:8080/v1/alias \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "u_123",
    "previousId": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "messageId": "m-0005"
  }'
```

```json
{
  "accepted": true,
  "duplicate": false,
  "quarantined": false,
  "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "message_id": "m-0005",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "received_at": "2026-12-28T10:00:00Z"
}
```

---

#### 4.8 `POST /v1/batch`

SDKs require non-negative integer receipt counts. `received` must equal both the submitted chunk size and `accepted + duplicates + rejected`. A negotiated request may receive a valid v1 fallback only when both `receipt_version` and `results` are absent and the v1 totals/errors/IDs are consistent (§2.4). On a missing or inconsistent receipt the queued SDKs keep the batch behind retry backoff with the original message IDs. The synchronous server SDK surfaces `invalid_response` for an invalid JSON receipt. Earlier chunks may already have committed.

| Property | Value |
|---|---|
| Purpose | Ingest up to 2,500 Segment method calls in one request, returning per-record results |
| Auth scope | `ingest:write` |
| Idempotency | Per item `messageId` → `(event_id)`; duplicates are per-record `errors[]` entries |
| Rate limit | 120 requests/min; event quota 5,000/s, 300,000/min, 3,600,000/h (each event counts) |
| Request size | ≤ 512,000 bytes envelope; ≤ 32,768 bytes per item; ≤ 2,500 items |
| Side effects | One transaction per batch writer group: all accepted items persisted before the response (I1) |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `batch` | array of object | **Yes** | — | 1–2,500 items; each item must have `type` ∈ `identify` \| `track` \| `page` \| `screen` \| `group` \| `alias` and the required fields of that call |
| `context` | object | No | `{}` | Merged into every item's `context` (item-level keys win) |
| `integrations` | object | No | `{}` | Merged into every item's `integrations` |

**Responses:**

| Status | Body |
|---|---|
| `202` | Batch result: `request_id`, `received`, `accepted`, `duplicates`, `rejected`, `errors[]` (§2.4). With request header `X-OpenEngage-Receipt-Version: 2`, additionally numeric `receipt_version: 2` and per-index `results[]` (exactly the v1 counts/errors plus those two fields — §2.4). Returned for every structurally valid batch envelope, even when `accepted = 0` |
| `400` | `invalid_json`, `invalid_payload` (missing/empty `batch`, item not an object, unknown item `type`), `missing_identity` (not used at envelope level — it is per item) |
| `403` | `financial_source_untrusted` when any item is a `track` `order_completed`/`order_refunded` from a key not allowlisted by configured `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS`; whole batch is rejected before ingestion with no partial writes for both v1 and negotiated v2 (returns Problem Details, not a `202` receipt) |
| `409` | Not a batch duplicate outcome: duplicates are reported in the `202` receipt (`duplicates` / per-record `duplicate_event`). Any whole-batch `409` response is ambiguous to clients — never confirm any row; `409 duplicate_event` is single-ingest only |
| `413` | `payload_too_large` (envelope > 512,000 bytes) |
| `422` | `invalid_payload` (more than 2,500 items) |
| `401`/`403`/`404`/`429`/`500`/`503` | Per §2.3 |

**Per-record error codes** (`errors[].code`): `duplicate_event`, `missing_identity`, `invalid_payload`, `schema_violation`, `payload_too_large`, `invalid_timestamp`, `event_out_of_retention`, `identity_quarantined` (message explains; the record is accepted with `quarantined: true` — see note), `id_conflict` (negotiated v2 only: same `messageId` within the dedupe window with changed canonical content; counted in `rejected`, never `duplicates`; unnegotiated v1 and single ingest keep `duplicate_event`, and legacy NULL-fingerprint rows also keep `duplicate_event`). A rejected item may emit several `errors[]` entries at the same `index` for distinct field-level violations of the same code; clients count unique rejected indexes.

> **Quarantine inside a batch:** an item whose identifiers conflict with another profile is still accepted under its own resolved profile and counted in `accepted`; the conflict is recorded in `identity.merge_log` (`action = 'quarantine'`, `status = 'open'`) and reported in `errors[]` with `code: "identity_quarantined"` while `index` remains accepted. To keep the `received = accepted + duplicates + rejected` invariant, `identity_quarantined` entries are **informational** and are the only error entries whose item is counted in `accepted`. In a negotiated v2 receipt (§2.4) the same item appears in `results[]` as `status: "accepted"`, `code: "identity_quarantined"` — never as `rejected`.

**Example**

```bash
curl -sS -X POST http://localhost:8080/v1/batch \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "context": { "library": { "name": "analytics.js", "version": "2.11.1" } },
    "batch": [
      {
        "type": "identify",
        "userId": "u_123",
        "messageId": "m-0101",
        "traits": { "country": "TR" }
      },
      {
        "type": "track",
        "userId": "u_123",
        "event": "cart_item_added",
        "messageId": "m-0102",
        "properties": { "sku": "SKU-1" }
      },
      {
        "type": "track",
        "userId": "u_123",
        "event": "cart_item_added",
        "messageId": "m-0103",
        "properties": { "sku": "SKU-2", "price": "not-a-number" }
      },
      {
        "type": "track",
        "userId": "u_123",
        "event": "cart_item_added",
        "messageId": "m-0102",
        "properties": { "sku": "SKU-1" }
      }
    ]
  }'
```

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "received": 4,
  "accepted": 2,
  "duplicates": 1,
  "rejected": 1,
  "errors": [
    {
      "index": 2,
      "messageId": "m-0103",
      "field": "properties.price",
      "code": "schema_violation",
      "message": "expected type number, got string"
    },
    {
      "index": 3,
      "messageId": "m-0102",
      "field": "messageId",
      "code": "duplicate_event",
      "message": "event already accepted within the dedupe window"
    }
  ]
}
```

**Negotiated v2 variant of the example above** (same batch, request header `X-OpenEngage-Receipt-Version: 2`; the submitted `messageId`s are `m-0101`, `m-0102`, `m-0103`, `m-0102`):

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "received": 4,
  "accepted": 2,
  "duplicates": 1,
  "rejected": 1,
  "receipt_version": 2,
  "results": [
    { "index": 0, "messageId": "m-0101", "status": "accepted", "code": null },
    { "index": 1, "messageId": "m-0102", "status": "accepted", "code": null },
    { "index": 2, "messageId": "m-0103", "status": "rejected", "code": "schema_violation" },
    { "index": 3, "messageId": "m-0102", "status": "duplicate", "code": "duplicate_event" }
  ],
  "errors": [
    {
      "index": 2,
      "messageId": "m-0103",
      "field": "properties.price",
      "code": "schema_violation",
      "message": "expected type number, got string"
    },
    {
      "index": 3,
      "messageId": "m-0102",
      "field": "messageId",
      "code": "duplicate_event",
      "message": "event already accepted within the dedupe window"
    }
  ]
}
```

Without the negotiation header, the identical request returns the v1 example above with no `receipt_version`/`results` keys. A malformed v2 receipt (duplicate/missing index, mismatched `messageId`, inconsistent totals) must never cause a queued SDK to drop rows (§2.4).

---

### 4.9 Size and batch limits (v0.1 contract)

| Limit | Value | Enforcement |
|---|---|---|
| Single ingest request body | 32,768 bytes | `413 payload_too_large` |
| Batch envelope | 512,000 bytes | `413 payload_too_large` |
| Per-event size inside batch | 32,768 bytes (canonical JSON serialization of the item, UTF-8) | Per-record `errors[]` entry `payload_too_large`; HTTP `202` |
| Batch items | 2,500 | `422 invalid_payload` |
| `messageId` | ≤ 100 chars | `422 invalid_payload` |
| `userId` / `anonymousId` | ≤ 256 chars | `422 invalid_payload` |
| Event type | ≤ 100 chars, `^[a-z][a-z0-9_]*$` | `422 invalid_payload` |
| Properties key count | ≤ 500 | `422 invalid_payload` |
| Property key length | ≤ 256 chars | `422 invalid_payload` |
| JSON nesting depth | ≤ 32 | `422 invalid_payload` (`errors[].code = "max_depth_exceeded"`) |
| Dedupe window | 24 h default (registry `ingest.dedupe_window_hours`, allowed 24–72 h) | Duplicate → `409` / per-record |
| Future timestamp skew | 300 s | `422 invalid_timestamp` |
| Retention rejection | `occurred_at < now - 30 d` (default) | `422 event_out_of_retention` |

### 4.10 Validation behaviour

| Case | Single endpoint | Batch |
|---|---|---|
| Malformed JSON | `400 invalid_json` | `400 invalid_json` |
| `batch` missing/empty/not array | n/a | `400 invalid_payload` |
| Item `type` unknown | n/a | `400 invalid_payload` (envelope) |
| Missing both `userId` and `anonymousId` | `400 missing_identity` | Per-record error `missing_identity` |
| `track` without `event` or non-snake_case `event` | `422 invalid_payload` | Per-record error `invalid_payload` |
| `alias` without `previousId` | `422 invalid_payload` | Per-record error `invalid_payload` |
| `group` without `groupId` | `422 invalid_payload` | Per-record error `invalid_payload` |
| `messageId` > 100 chars | `422 invalid_payload` | Per-record error `invalid_payload` |
| `timestamp` invalid or > now + 300 s | `422 invalid_timestamp` | Per-record error `invalid_timestamp` |
| `timestamp` older than retention | `422 event_out_of_retention` | Per-record error `event_out_of_retention` |
| `properties`/`traits`/`context` not an object | `422 invalid_payload` | Per-record error `invalid_payload` |
| Unknown top-level field | Ignored | Ignored per item |
| `properties` with arbitrary keys (default mode) | Stored verbatim → `200` | Stored verbatim → counted `accepted` |
| `properties` violating an opted-in strict JSON Schema 2020-12 (`events.event_schemas` row with `mode = 'strict'` for this event type) | `202` + `errors[]` + row in `events.event_quarantine` | Per-record error `schema_violation` + quarantine row |
| Duplicate `messageId` (same canonical content) | `409 duplicate_event` | Counted `duplicates` + `errors[]` entry; negotiated v2: `results[]` entry `status: "duplicate"`, `code: "duplicate_event"` (v1 may omit the duplicate error entry) |
| Changed canonical content under same `messageId` | `409 duplicate_event` (single stays v1) | Unnegotiated v1 and legacy NULL-fingerprint rows keep `duplicate_event`; negotiated v2: counted `rejected` with `results[]` `status: "rejected"`, `code: "id_conflict"` and `errors[]` `id_conflict` |
| Malformed/ambiguous `202` receipt (client-side) | n/a (single stays v1) | Queued SDK drops **no** rows: keeps batch with original `messageId`s (§1.6 budget), backs off, surfaces safe `invalid_response`. Applies to invalid/contradictory totals/indexes/`messageId`s/errors in v2 or v1 fallback; a valid v1 fallback with both `receipt_version` and `results` absent is accepted (§2.4) |
| Identifier of an erased profile | New profile + new DEK created; `reason = 'erasure'` suppression blocks sends; `200` accepted | Same per item |
| Shared identifier conflict | `200` with `quarantined: true` | Counted `accepted` + informational `identity_quarantined` error entry |
| Untrusted financial `track` (`order_completed`/`order_refunded`) with `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` configured | `403 financial_source_untrusted` before ingestion | Whole batch `403 financial_source_untrusted` before ingestion (v1 and v2), no partial writes |
| Body > limit | `413 payload_too_large` | `413` > 512,000; per-record if item > 32,768 |
| Wrong `Content-Type` | `415 unsupported_media_type` | `415 unsupported_media_type` |

**SDK event catalog (A02): conditional financial source enforcement, not schema validation.** The authoritative machine-readable catalog is `crates/contracts/fixtures/event-catalog.json` (human mirror: `docs/sdk-event-catalog.md`), covering `product_viewed`, `checkout_started`, `order_completed`, `order_refunded`, and `notification_opened` with owner, exact trigger, source trust, consent purpose, identity, deduplication key, typed properties, example payloads, and migration rules. Operators can opt in to source enforcement for financial events (`order_completed`, `order_refunded`) with `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS`: unset preserves legacy acceptance, configured empty/malformed fails closed for financial events, and a valid allowlist accepts only the listed authenticated API key UUID identifiers (`Principal.api_key_id`, never secret keys) for `track` financial events on single endpoints and whole batches (v1/v2, no partial writes); untrusted requests get `403 financial_source_untrusted`. A client-set `context`/`source`/tag never confers backend trust. The catalog property schemas and all other event names are **still not enforced** generically: any snake_case event name and any property shape are accepted unless an operator opts in to a strict `events.event_schemas` row; source enforcement must not be described as catalog schema validation. Financial events remain catalogued as trusted-backend-only (`financial_backend_required`, support status `planned`) — emitted from the customer backend's committed transaction/outbox via the server SDK and sent separately from client batches, never from a client page/screen observation. See §5.3.

Strict event schema registry: rows in `events.event_schemas` (`event_type, version, json_schema jsonb, mode ('permissive'|'strict'), status ('draft'|'active'|'deprecated'), created_by, created_at, updated_at`) define JSON Schema 2020-12 schemas for `properties`. Default mode is permissive (no schema rows). Strict validation is opt-in; a strict-schema failure never drops the record silently: it is quarantined in `events.event_quarantine` (`quarantine_id, event_id, message_id, event_type, schema_version, errors, payload_redacted, payload_sha256, received_at, expires_at`; 30-day retention) and reported with `202` + `errors[]`. Quarantine replay/management API is not part of v0.1 (`OUT_OF_SCOPE_V1`; operator SQL only).

---

## 5. SDK and wire contracts

### 5.1 JS Web SDK (`sdks/web-js`)

The SDK is browser-only in v0.1; it sends Segment-compatible JSON over `fetch` with `X-Write-Key` (or `Authorization: Bearer`). No auto-capture.

**Function surface**

| Function | Signature | Behaviour |
|---|---|---|
| `init` | `init(options) → client` | Loads persisted identity/queue/consent, starts the 10 s flush timer, attaches `visibilitychange` flush. Idempotent per page; calling again returns the same client |
| `identify` | `identify(userId, traits?, options?) → Promise<Ack>` | Enqueues an `identify` call, persists `userId`/`traits`, and holds subsequent events until the identify is acknowledged (identity-ack ordering) |
| `track` | `track(event, properties?, options?) → Promise<Ack>` | Enqueues a `track` call |
| `page` | `page(name?, properties?, options?) → Promise<Ack>` | Enqueues a `page` call; `name` optional |
| `screen` | `screen(name, properties?, options?) → Promise<Ack>` | Enqueues a `screen` call (mobile-first; accepted on web) |
| `group` | `group(groupId, traits?, options?) → Promise<Ack>` | Enqueues a `group` call; stored as a plain event in v0.1 (no B2B model) |
| `alias` | `alias(previousId, newId, options?) → Promise<Ack>` | Enqueues an `alias` call (identity link; server merge/quarantine rules apply) |
| `reset` | `reset() → Promise<void>` | Best-effort `flush()` of the current queue, clears stored `userId`/traits, rotates `anonymousId`; queued envelopes keep the identity they were created with |
| `flush` | `flush() → Promise<FlushResult>` | Immediately sends the queue; resolves with `{ sent, duplicates, rejected, errors }` |
| `consent` | `consent(input) → Promise<ConsentResult>` | Persists consent locally and, when a `userId` is known, records consent via `POST /v1/profiles/{user_id}/consents` for each channel × purpose; returns `{ queued: boolean, reason?: string }` |

**`consent(input)` shape:** `input = { grants: Array<{ channel: "email" | "sms" | "webhook", purpose: string, status: "granted" | "denied" | "revoked" }> }` (vocabulary per §6.10). **SDK `library.name` values:** web-js `openengage-web-js`, android `openengage-android`, ios `openengage-ios`, server-rust `openengage-server-rust`.

**Options**

| Option | Type | Default | Constraints |
|---|---|---|---|
| `writeKey` | string | required | API key with `ingest:write` |
| `apiHost` | string | `http://localhost:8080` | Base URL; `/v1/...` appended |
| `flushIntervalMs` | number | `10000` | 1,000–600,000 |
| `flushAt` | number | `20` | 1–250; also splits at 250 events per batch |
| `maxQueueEvents` | number | `5000` | ≥ 1 |
| `maxQueueBytes` | number | `4194304` | ≥ 65536 |
| `persist` | boolean | `true` | localStorage persistence |
| `onError` | function | no-op | Called with `(problem, envelope)` on non-retryable failures |
| `onQueueDrop` | function | no-op | Called with the dropped envelope when the queue cap is hit |

**Event envelope (SDK → server)**

| Field | Type | Required | Default | Notes |
|---|---|---|---|---|
| `type` | string | Yes | — | `identify` \| `track` \| `page` \| `screen` \| `group` \| `alias` |
| `userId` | string | Conditional | — | From local identity |
| `anonymousId` | string | Conditional | generated | `anon_<uuidv7hex>`, persisted in `localStorage["openengage:anonymous_id:v1"]` |
| `messageId` | string | Yes | UUID v4/v7 | `crypto.randomUUID()` when available |
| `timestamp` | string | Yes | now | RFC 3339 UTC |
| `event` | string | track only | — | snake_case |
| `name` | string | page only | — | optional |
| `traits` | object | identify only | — | |
| `properties` | object | track/page only | — | |
| `context` | object | Yes | — | `{ library: { name: "openengage-web-js", version: "0.1.0" }, page: { path, referrer, title, url }, userAgent, locale, timezone }` |

**Offline queue semantics**

- Storage keys: `openengage:queue:v1` (array of envelopes), `openengage:identity:v1` (`{userId, traits}`), `openengage:anonymous_id:v1`, `openengage:consent:v1`.
- Every call is persisted **before** the promise resolves with `{ queued: true, messageId }`; navigation/refresh/offline loses no queued event.
- The queue is drained in FIFO order, in batches up to 250 events or 400,000 bytes (`POST /v1/batch`), whichever is smaller.
- When `maxQueueEvents` or `maxQueueBytes` would be exceeded, the **oldest** event is dropped and `onQueueDrop(envelope)` is called; the counter is exposed as `client.droppedCount`. Dropping is never silent.
- On `reset()` the queue is not cleared; events already queued retain their original `anonymousId`/`userId`.
- Consent: if all purposes are `false`, `track`/`page`/`identify` resolve `{ queued: false, reason: "consent_denied" }` and nothing is queued.

**Retry and backpressure**

| Response | SDK behaviour |
|---|---|
| `202` batch (valid receipt) | Remove **only** items the valid receipt closes; invoke `onError` per rejected item — **only for a receipt that validates** (§2.4): negotiated v2 requires numeric `receipt_version: 2`, unique `results[]` indexes covering `0..received−1`, per-index `messageId` match, consistent totals, and per-index `errors[]` agreeing with result status/code (repeated index allowed only for same-code field-level rejection entries; `id_conflict` is a rejected outcome, `identity_quarantined` accepted-with-warning); a v1 fallback is valid only when both `receipt_version` and `results` are absent and v1 totals/`errors[]` indexes/IDs are consistent (v1 may omit duplicate errors). A malformed or ambiguous `202` removes **nothing**: keep the batch with its original `messageId`s (§1.6 budget), back off, surface safe `invalid_response` (code only, no envelope) |
| `200` single ingest | Treat as accepted; remove from queue |
| `409 duplicate_event` (single ingest only) | Treat as accepted; remove from queue. A batch request is never single-ingest semantics, even when it contains one item: whole-batch `409` is ambiguous (below) |
| `200`/`204`/other non-`202` `2xx` batch, or any batch `409` | Ambiguous: keep the whole batch with its original `messageId`s (§1.6 budget), back off, surface one safe `invalid_response` (code only, no envelope); only HTTP `202` with a valid receipt confirms batch rows. Applies to a 1-item batch too, and to every whole-batch `409` (including `duplicate_event`) |
| `401`/`403` (credentials/source policy) | Pause the queue instead of dropping rows: preserve every row and `messageId`, surface the safe Problem once (no envelope), and resume only after credentials/key or source policy configuration changes (SDK-specific credential fingerprint). Never silently discard or retry in a hot loop while the credential/policy is unchanged |
| `429` | Read `Retry-After` seconds (default 1, min 1, max 3600); pause the queue until then; do not drop events; preserve batch `messageId`s |
| `5xx`, network error, timeout (10 s `AbortController`) | Exponential backoff `min(60000, 1000 * 2^attempt)` ms + 0–200 ms jitter; keep events queued; retry on next timer tick |
| `413` | Split when possible: for a batch with more than one item, halve the batch cap and retry the same rows/messageIds; a single-item or unsplittable `413` is non-retryable (remove, `onError`, counted `rejected`) |
| `400`, `410`, `415`, `422` | Non-retryable: remove the batch from the queue, invoke `onError(problem, envelope)` for each envelope; `flush()` result counts them in `rejected` |

**Example: SDK usage**

```js
import openengage from "@openengage/web-js";

openengage.init({ writeKey: "oe_test_7Qm2x8Vb1Nc4Rt6Yz9Ka3Ld5Pw8Ss0Uf2Hj", apiHost: "http://localhost:8080" });

openengage.track("product_viewed", { sku: "SKU-1", price: 19.99 });
openengage.identify("u_123", { email: "jane@example.com", country: "TR" });
openengage.page("Product", { path: "/p/SKU-1" });
await openengage.flush();
```

**Example: batched wire request body emitted by the SDK**

```json
{
  "batch": [
    {
      "type": "track",
      "anonymousId": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "messageId": "6f1c2a7e-4b8d-4f0a-9e3c-1a2b3c4d5e6f",
      "timestamp": "2026-12-28T09:59:58Z",
      "event": "product_viewed",
      "properties": { "sku": "SKU-1", "price": 19.99 },
      "context": {
        "library": { "name": "openengage-web-js", "version": "0.1.0" },
        "page": { "path": "/p/SKU-1", "referrer": "https://example.com/", "title": "Product" },
        "locale": "tr-TR",
        "timezone": "Europe/Istanbul"
      }
    },
    {
      "type": "identify",
      "anonymousId": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "userId": "u_123",
      "messageId": "7a2d3b8f-5c9e-4a1b-8f4d-2b3c4d5e6f70",
      "timestamp": "2026-12-28T09:59:59Z",
      "traits": { "email": "jane@example.com", "country": "TR" },
      "context": {
        "library": { "name": "openengage-web-js", "version": "0.1.0" },
        "locale": "tr-TR"
      }
    }
  ]
}
```

### 5.2 Server SDKs (generic wire contract)

Server-side SDKs (`sdks/server-rust`, plus web-js/android/ios clients) are thin HTTP clients over the same endpoints; there is no separate wire format. SDK packaging/language details are owned by the SDK specs; this document owns only the wire contract every SDK must speak:

- Auth: `X-Write-Key` (or `Authorization: Bearer`) carrying a key with `ingest:write` for ingest calls; admin calls use `Authorization: Bearer` with the endpoint's scope (§1.3).
- Identity: generate a UUID v7 `messageId` per call when the caller does not supply one; preserve caller-supplied `messageId` values across retries (dedupe depends on it, §1.6).
- Retries: retry `429` (honouring `Retry-After`), `5xx` and network errors with exponential backoff; never retry other `4xx`. Surface non-2xx responses as the RFC 9457 Problem Details fields of §2.1 (`code`, `errors[]` included).
- Batching/flush semantics mirror §5.1 where the SDK queues offline.
- Batch receipts: queued SDKs send `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch` and validate the negotiated receipt (valid v2, or valid v1 fallback only when both `receipt_version` and `results` are absent) before dropping any row (§2.4); without the header the v1 receipt is unchanged. Negotiated v2 reports changed canonical content for an existing `messageId` as rejected `id_conflict`; unnegotiated v1 and single ingest keep `duplicate_event`. Single ingest calls remain v1. The synchronous server SDK surfaces a malformed receipt as safe `invalid_response` (code/counts only, never envelope values) and, for multi-chunk `batch(...)`, returns per-chunk confirmed/ambiguous/unattempted outcomes with original caller indexes — earlier chunks having committed never makes a later ambiguous chunk "rejected". Only HTTP `202` with a valid receipt confirms a batch chunk; non-`202` `2xx` and every whole-batch `409` (even a 1-item chunk) stay ambiguous with their original `messageId`s, and `409 duplicate_event` is a duplicate outcome only on single ingest. The synchronous SDK has no persistent queue: `401`/`403` surface the typed Problem without retry, and a server `413` surfaces the typed Problem (its chunks are already ≤250 items / 400,000 bytes, below the server envelope cap; it does not dynamically re-split).
- **No privileged keys in client SDKs.** Web/mobile SDKs hold only an `ingest:write` write key; they never hold `admin`/`privacy:erase` keys and never call admin, profile-mutation, consent-record, or privacy endpoints directly. Server privacy operations (erasure, export, retention purge) run through the customer's authenticated backend. **Local consent ≠ server consent sync:** a client SDK may gate queueing on locally persisted consent, but recording consent server-side (§6.10, `admin` scope, internal `user_id`) is a backend operation; until a user-bound backend operation exists (A03, planned), unsupported direct client sync must fail explicitly with reason `requires_backend` — never a silent success, a fabricated sync, or a privileged-key workaround. The same `requires_backend` result applies to any other direct client attempt at a server privacy operation.
- Event catalog: ship the §5.3 catalog examples/triggers in SDK docs; do not claim the server enforces catalog source trust or schemas yet.

### 5.3 SDK event catalog (A02)

Authoritative machine-readable catalog: `crates/contracts/fixtures/event-catalog.json` (`catalog_version: 1`; human mirror `docs/sdk-event-catalog.md`, validated by `crates/contracts` tests). It defines five canonical events — `product_viewed`, `checkout_started`, `order_completed`, `order_refunded`, `notification_opened` — each with owner, exact trigger, source kind and trust level, consent purpose, identity requirement, deduplication key, typed/required `properties`, a full example `track` envelope, an invalid-example description, and migration rules. Two distinctions are normative in every SDK doc that cites the catalog:

- **`support_status: "supported"`** (`product_viewed`, `checkout_started`): client-observable events an integrator may emit from web/mobile SDKs today under the catalog trigger/dedup rules.
- **`support_status: "planned"`** (`order_completed`, `order_refunded`, `notification_opened`): the catalog shape is defined, but trusted emission is planned — financial events require the customer backend (committed transaction + source outbox, server SDK; `trust: "financial_backend_required"`, money as integer `amount_minor` + ISO-4217 `currency`), and `notification_opened` requires verified-interaction capture (delivery/receipt/display is never an open).

**Enforcement status: conditional financial source only; schema validation is `not_enforced`.** With `OPENENGAGE_FINANCIAL_EVENT_KEY_IDS` configured, the server enforces the financial-event source allowlist against `Principal.api_key_id` (`403 financial_source_untrusted`, whole batch rejected for v1/v2, no partial writes — §4.10); unset preserves legacy acceptance and empty/malformed config fails closed for financial events. Catalog property schemas and all other events remain unenforced; a client cannot self-certify as a backend. Per-event schema validation remains the opt-in strict registry (§4.10), with old queued envelopes remaining readable across catalog versions (§15.2).

---

## 6. Profiles, identity, consents and DSAR export endpoints

A profile that was erased returns `410 user_erased`; a missing profile returns `404 profile_not_found`.

### 6.1 `GET /v1/profiles/{user_id}`

| Property | Value |
|---|---|
| Purpose | Fetch one canonical profile with identifiers and attributes |
| Auth scope | `read` |
| Path params | `user_id` (string, required, `^usr_[0-9a-f]{32}$` — other format → `422 invalid_payload`) |
| Query params | `include_pii` (boolean, default `false`). `true` requires `owner`/`admin` role and returns unmasked email/phone (audit `profile.pii.read_unmasked`); members always get masked values |
| Idempotency | Read-only |
| Rate limit | 600 requests/min |
| Latency target | p95 ≤ 50 ms |

**Responses**

| Status | Body |
|---|---|
| 200 | Profile object (§3.1) |
| 404 | `profile_not_found` |
| 410 | `user_erased` |
| 400/401/403/429/500/503 | §2.3 |

```bash
curl -sS http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "anonymous_id": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "identifiers": [
    { "type": "anonymous_id", "value": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "created_at": "2026-12-20T08:59:00Z" },
    { "type": "external_id", "value": "u_123", "created_at": "2026-12-20T09:00:00Z" },
    { "type": "email", "value": "j***@example.com", "created_at": "2026-12-20T09:00:00Z" }
  ],
  "attributes": {
    "country": "TR",
    "city": "Istanbul",
    "language": "tr-TR",
    "timezone": "Europe/Istanbul",
    "plan": "pro",
    "signup_at": "2026-12-20T09:00:00Z",
    "cart_items": 2
  },
  "status": "active",
  "merged_into": null,
  "erased_at": null,
  "first_seen_at": "2026-12-20T08:59:00Z",
  "last_seen_at": "2026-12-28T09:59:59Z",
  "created_at": "2026-12-20T08:59:00Z",
  "updated_at": "2026-12-28T09:59:59Z",
  "event_count": 142,
  "suppressed": false,
  "suppression_reasons": [],
  "pii_unmasked": false
}
```

---

### 6.2 `GET /v1/profiles/{user_id}/events`

| Property | Value |
|---|---|
| Purpose | List a profile's events (newest first) |
| Auth scope | `read` |
| Path params | `user_id` (required) |
| Query params | `limit` (default 50, max 200), `cursor`, `type` (optional, snake_case event type filter), `from` (optional RFC 3339, inclusive), `to` (optional RFC 3339, exclusive) |
| Idempotency | Read-only |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [Event…], "next_cursor": … }` (§3.2); `404 profile_not_found`; `410 user_erased`; `422 invalid_payload` (bad `from`/`to`/`type`); `422 invalid_cursor`.

Events are only available within raw retention (default 30 days).

```bash
curl -sS "http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5/events?limit=2&type=cart_item_added" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "type": "cart_item_added",
      "occurred_at": "2026-12-28T09:59:58Z",
      "received_at": "2026-12-28T10:00:00Z",
      "properties": { "sku": "SKU-1", "price": 19.99, "quantity": 2 },
      "message_id": "m-0001",
      "anonymous_id": "anon_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "source": "http"
    }
  ],
  "next_cursor": null
}
```

---

### 6.3 `DELETE /v1/profiles/{user_id}`

| Property | Value |
|---|---|
| Purpose | Start an erasure saga for the profile (same as `POST /v1/privacy/erasure` with `reason: "user_request"`) |
| Auth scope | `privacy:erase` |
| Path params | `user_id` (required) |
| Request body | none (optional `{"reason": "user_request"\|"legal"\|"admin"}`) |
| Idempotency | `Idempotency-Key` supported; duplicate while pending/in_progress → `409 erasure_in_progress`; already erased → `410 user_erased` |
| Rate limit | 60 requests/min |
| Side effects | Creates an `identity.deletion_requests` row with the nine steps and enqueues `erasure.step` jobs (block sends, destroy DEK, delete identity/events/delivery/analytics rows, destination delete, canary reads, audit bundle). Key destruction ≤ 60 s; hot tables ≤ 5 min; full saga ≤ 24 h |

**Responses:** `202` ErasureRequest (§3.10, `status: "pending"`); `404 profile_not_found`; `409 erasure_in_progress`; `410 user_erased`; `401/403/429/5xx` per §2.3.

```bash
curl -sS -X DELETE http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "related_user_ids": [],
  "status": "pending",
  "reason": "user_request",
  "requested_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "requested_at": "2026-12-28T10:00:00Z",
  "started_at": null,
  "key_destroyed_at": null,
  "completed_at": null,
  "canary_result": {},
  "audit_bundle": null,
  "error": null,
  "updated_at": "2026-12-28T10:00:00Z",
  "steps": [
    { "step_name": "block_sends", "step_order": 1, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "destroy_dek", "step_order": 2, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_identity_rows", "step_order": 3, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_events", "step_order": 4, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_delivery_rows", "step_order": 5, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_analytics_rows", "step_order": 6, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "destination_delete", "step_order": 7, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "canary_reads", "step_order": 8, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "audit_bundle", "step_order": 9, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" }
  ]
}
```

---

### 6.4 `POST /v1/profiles/merge`

| Property | Value |
|---|---|
| Purpose | Merge `source_user_id` into `target_user_id`, with dry-run |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 120 requests/min |
| Side effects | On real merge: reassign events/memberships/consents/identifiers/waits to target, append `identity.merge_log` (`action = "merge"`, `status = "applied"`, `trigger_type = "merge_api"` with before/after snapshots and provenance), emit audit `profile.merged`, mark dirty user. Dry run has no side effects |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `target_user_id` | string | **Yes** | — | Surviving profile; must exist and not be erased |
| `source_user_id` | string | **Yes** | — | Merged into target; must differ from target, exist, not be erased, not already merged |
| `dry_run` | boolean | No | `false` | `true` returns the plan without side effects |
| `reason` | string | No | `null` | ≤ 500 chars; stored in `merge_log.provenance` and audit payload |

**Responses**

| Status | Body |
|---|---|
| 200 | MergeResult (§3.15); for `dry_run: true`, `merge_id` and `created_at` are `null`, `moved` contains counts and `conflicts` lists identifiers present on both profiles with different values |
| 404 | `profile_not_found` |
| 410 | `user_erased` (either profile) |
| 409 | `merge_conflict` (same user, already merged, etc.) |
| 422 | `invalid_payload` |

```bash
curl -sS -X POST http://localhost:8080/v1/profiles/merge \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: merge-01" \
  -d '{
    "target_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "source_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6",
    "dry_run": true,
    "reason": "support ticket 1234"
  }'
```

```json
{
  "dry_run": true,
  "merge_id": null,
  "action": "merge",
  "status": "applied",
  "trigger_type": "merge_api",
  "source_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6",
  "target_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": null,
  "moved": {
    "events": 120,
    "identifiers": 2,
    "consents": 1,
    "memberships": 3,
    "open_runs": 1
  },
  "conflicts": []
}
```

---

### 6.5 `POST /v1/profiles/merges/{merge_id}/unmerge`

| Property | Value |
|---|---|
| Purpose | Undo the most recent deterministic merge (≤ 30 days old) using the recorded provenance |
| Auth scope | `admin` |
| Path params | `merge_id` (required) |
| Request body | optional `{ "reason": string (≤ 500) }` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 120 requests/min |
| Side effects | Inserts a `merge_log` row with `action = "unmerge"`/`status = "applied"` and `reverts_merge_id = merge_id`, marks the original merge `status = "reverted"`, restores identifiers/rows recorded in provenance to the source profile, emits audit `profile.unmerged`, marks both users dirty. **Does not** reverse sends, provider events, or destination uploads |

**Rules (hard constraints)**

| Rule | Error when violated |
|---|---|
| The merge must be the most recent deterministic merge (`trigger_type` `identify`, `alias`, or `merge_api`) for the target profile | `409 unmerge_not_latest` |
| The merge must be ≤ 30 days old | `409 unmerge_window_expired` |
| Neither the target nor the source profile may be erased | `410 user_erased` |
| Unknown `merge_id` | `404 merge_not_found` |

**Responses:** `200`:

```json
{
  "merge_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cd",
  "unmerged": true,
  "action": "unmerge",
  "source_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6",
  "target_user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "unmerged_at": "2026-12-28T10:15:00Z"
}
```

```bash
curl -sS -X POST http://localhost:8080/v1/profiles/merges/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cd/unmerge \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "reason": "merged in error" }'
```

---

### 6.6 `POST /v1/profiles/{user_id}/suppress`

| Property | Value |
|---|---|
| Purpose | Suppress a profile for a channel (or all channels) so the policy gates block future sends |
| Auth scope | `admin` |
| Path params | `user_id` (required) |
| Idempotency | Natural-key idempotent: repeated calls return `200` with the same state |
| Rate limit | 120 requests/min |
| Side effects | Upsert `delivery.suppressions` (`PK (channel, recipient_hash)`; `recipient_hash` is the keyed HMAC of the address); audit `profile.suppressed`; optionally exit open journey runs |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `reason` | string | **Yes** | — | `bounce` \| `complaint` \| `unsubscribe` \| `manual` \| `erasure` \| `twilio_opt_out` \| `invalid` (the `delivery.suppressions.reason` vocabulary) |
| `channel` | string | No | `all` | `email` \| `sms` \| `webhook` \| `all` (when `all`, one row is written for each of `email`, `sms`, `webhook`) |
| `cancel_open_runs` | boolean | No | `false` | When `true`, open runs of this user are set to `exited` with reason `suppressed` |
| `expires_at` | string \| null | No | `null` | RFC 3339; `null` = no expiry (suppressions are kept indefinitely) |

**Responses:** `200`:

```json
{
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "suppressed": true,
  "channel": "all",
  "reason": "manual",
  "suppressed_at": "2026-12-28T10:30:00Z",
  "expires_at": null,
  "cancelled_open_runs": 0
}
```

```bash
curl -sS -X POST http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5/suppress \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "reason": "manual", "channel": "all", "cancel_open_runs": false }'
```

Errors: `404 profile_not_found`, `410 user_erased`, `422 invalid_payload`.

---

### 6.7 `POST /v1/profiles/{user_id}/export`

| Property | Value |
|---|---|
| Purpose | DSAR access export (GDPR Art. 15 / KVKK Art. 11): profile, identifiers, events, consents, sends, erasure requests, suppressions, segment memberships, journey runs |
| Auth scope | `admin` |
| Path params | `user_id` (required) |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 120 requests/min |
| Side effects | Insert `analytics.export_jobs` (`kind = "dsar_access"`), enqueue an `export.csv` job, write the file via `ObjectStore`, audit `privacy.dsar.exported` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `format` | string | No | `json` | `json` (default) or `csv` |

**Responses**

| Status | Body |
|---|---|
| `202` | ExportInfo (§3.15) with `kind: "dsar_access"`, `status: "pending"`; poll with §6.8 and download with §6.9 |
| `404` | `profile_not_found` |
| `410` | `user_erased` |
| `422` | `invalid_payload` (bad format) |

```bash
curl -sS -X POST http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5/export \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "format": "json" }'
```

```json
{
  "export_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "kind": "dsar_access",
  "status": "pending",
  "params": { "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "format": "json" },
  "row_count": null,
  "file_bytes": null,
  "content_type": "application/json",
  "download_url": null,
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:20:00Z",
  "started_at": null,
  "completed_at": null,
  "expires_at": null,
  "error": null
}
```

**DSAR bundle** (file content served by `GET /v1/exports/{export_id}`):

```json
{
  "exported_at": "2026-12-28T10:20:02Z",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "profile": { "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "attributes": { "country": "TR" } },
  "identifiers": [ { "type": "email", "value": "jane@example.com", "created_at": "2026-12-20T09:00:00Z" } ],
  "events": [],
  "consents": [
    { "consent_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d3", "channel": "email", "purpose": "marketing", "status": "granted", "source": "api", "occurred_at": "2026-12-28T09:30:00Z", "recorded_at": "2026-12-28T09:30:00Z" }
  ],
  "sends": [],
  "erasure_requests": [],
  "suppressions": [],
  "segment_memberships": [],
  "journey_runs": []
}
```

- `profile`: the Profile object (§3.1) with identifiers decrypted (this is the data subject's own data).
- `identifiers`: decrypted identifiers.
- `events`: Event objects within raw retention, newest first.
- `consents`: full consent history.
- `sends`: SendLedgerRecord objects for this user.
- `erasure_requests`: ErasureRequest objects for this user.
- `suppressions`: objects `{ "channel", "reason", "created_at", "expires_at" }` (no hashes).
- `segment_memberships`: `{ "segment_id", "name", "matched_at", "source" }`.
- `journey_runs`: `{ "journey_id", "run_id", "status", "started_at", "ended_at" }`.
- `format=csv`: long-form CSV with header `section,id,timestamp,payload_json`, one row per record, CSV-formula-escaped.
- Export files are retained 7 days (`OPENENGAGE_EXPORT_RETENTION_DAYS`) and then deleted.

---

### 6.8 `GET /v1/profiles/{user_id}/export/{export_id}`

| Property | Value |
|---|---|
| Purpose | Poll an async DSAR export |
| Auth scope | `admin` |
| Path params | `user_id`, `export_id` |
| Rate limit | 120 requests/min |
| Responses | `200` ExportInfo (§3.15) — `status` ∈ `pending` \| `running` \| `completed` \| `failed` \| `cancelled`; `download_url` set when completed |
| Errors | `404 export_not_found`, `410 user_erased`, `401/403/429/5xx` |

```bash
curl -sS http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5/export/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "export_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "kind": "dsar_access",
  "status": "completed",
  "params": { "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "format": "json" },
  "row_count": 123456,
  "file_bytes": 48213012,
  "content_type": "application/json",
  "download_url": "/v1/exports/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:20:00Z",
  "started_at": "2026-12-28T10:20:00Z",
  "completed_at": "2026-12-28T10:20:02Z",
  "expires_at": "2027-01-04T10:20:02Z",
  "error": null
}
```

---

### 6.9 `GET /v1/exports/{export_id}` (download)

| Property | Value |
|---|---|
| Purpose | Download a completed export file (DSAR or segment) |
| Auth scope | `read` for both `kind = "dsar_access"` and `kind = "segment_members"` (download is a read; creating and polling are `admin` per §6.7/§6.8) |
| Path params | `export_id` |
| Rate limit | 600 requests/min |
| Responses | `200` with `Content-Type: application/json` (DSAR) or `text/csv` (segment), `Cache-Control: no-store`, `Content-Disposition: attachment; filename="<kind>-<export_id>.<ext>"`, `Content-Length` set |
| Errors | `404 export_not_found`, `409 export_not_ready` (pending/running), `409 export_failed`, `410 export_expired` (after `expires_at`), `403 insufficient_scope` |

```bash
curl -sS http://localhost:8080/v1/exports/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -o dsar-export.json
```

---


### 6.10 `POST /v1/profiles/{user_id}/consents`

| Property | Value |
|---|---|
| Purpose | Record a consent decision for a channel × purpose (append-only history; latest record per pair wins) |
| Auth scope | `admin` |
| Idempotency | Append-only; `Idempotency-Key` supported |
| Rate limit | 120 requests/min |
| Side effects | Insert `identity.consents`; audit `consent.recorded` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `channel` | string | **Yes** | — | `email` \| `sms` \| `webhook` (`webhook` is used by `ActivationPolicyGate` for destination deliveries) |
| `purpose` | string | **Yes** | — | 1–100 chars, `^[a-z][a-z0-9_]*$`; canonical values used by the gates: `marketing`, `transactional`, `analytics` |
| `status` | string | **Yes** | — | `granted` \| `denied` \| `revoked` |
| `source` | string | No | `api` | `api` \| `import` \| `webhook` \| `system` |
| `occurred_at` | string | No | now | RFC 3339; must be ≤ now + 300 s |
| `evidence` | object | No | `{}` | Non-PII evidence only; stored in `identity.consents.evidence`; not returned in ConsentRecord |

**Responses:** `201` ConsentRecord (§3.15); `404 profile_not_found`; `410 user_erased`; `422 invalid_payload`.

**Consent evaluation rules (latest record per `(channel, purpose)` by `occurred_at DESC, recorded_at DESC, consent_id DESC`):**

| Latest status for `(channel, purpose)` | `marketing` send | `transactional` send |
|---|---|---|
| `granted` | allowed | allowed |
| `denied` | blocked (`consent_required`) | blocked (`consent_required`) |
| `revoked` | blocked (`consent_required`) | blocked (`consent_required`) |
| no record | blocked (`consent_required`) | allowed unless suppressed |

For destination deliveries (`ActivationPolicyGate`, §10.4): `(channel="webhook", purpose="analytics")` latest status `denied` or `revoked` blocks; `granted` or no record allows. Suppression always blocks sends regardless of consent.

```bash
curl -sS -X POST http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5/consents \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "channel": "email",
    "purpose": "marketing",
    "status": "granted",
    "source": "api",
    "occurred_at": "2026-12-28T09:30:00Z"
  }'
```

```json
{
  "consent_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d3",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "channel": "email",
  "purpose": "marketing",
  "status": "granted",
  "source": "api",
  "occurred_at": "2026-12-28T09:30:00Z",
  "recorded_at": "2026-12-28T09:30:00Z"
}
```

---

### 6.11 `GET /v1/profiles/{user_id}/consents`

| Property | Value |
|---|---|
| Purpose | Read consent state |
| Auth scope | `read` |
| Path params | `user_id` |
| Query params | `history` (boolean, default `false`; `false` returns the latest record per channel × purpose; `true` returns all records), `limit`, `cursor` |
| Idempotency | Read-only |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [ConsentRecord…], "next_cursor": … }`; `404 profile_not_found`; `410 user_erased`.

```bash
curl -sS "http://localhost:8080/v1/profiles/usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5/consents" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "consent_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d3",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "channel": "email",
      "purpose": "marketing",
      "status": "granted",
      "source": "api",
      "occurred_at": "2026-12-28T09:30:00Z",
      "recorded_at": "2026-12-28T09:30:00Z"
    }
  ],
  "next_cursor": null
}
```

---

## 7. Segments and rule IR v1

### 7.1 Rule IR v1 JSON Schema (JSON Schema 2020-12)

Every dynamic segment `rule` is a single node. Attribute predicates read profile `attributes`. Event predicates count qualifying occurrences in a rolling window ending at `statement_timestamp()`.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://openengage.dev/schemas/segment-rule-v1.json",
  "title": "Open-Engage Segment Rule IR v1",
  "oneOf": [
    { "$ref": "#/$defs/attribute" },
    { "$ref": "#/$defs/event" },
    { "$ref": "#/$defs/group" },
    { "$ref": "#/$defs/not" }
  ],
  "$defs": {
    "attribute": {
      "type": "object",
      "additionalProperties": false,
      "required": ["type", "attribute", "op"],
      "properties": {
        "type": { "const": "attribute" },
        "attribute": { "type": "string", "pattern": "^[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*){0,3}$", "maxLength": 128 },
        "op": { "enum": ["eq", "neq", "in", "gt", "gte", "lt", "lte", "exists", "contains"] },
        "value": { "type": ["string", "number", "boolean", "array", "null"] }
      }
    },
    "event": {
      "type": "object",
      "additionalProperties": false,
      "required": ["type", "event", "window", "op", "count"],
      "properties": {
        "type": { "const": "event" },
        "event": { "type": "string", "pattern": "^[a-z][a-z0-9_]{0,99}$" },
        "window": { "type": "string", "pattern": "^P([1-9][0-9]*D|T([1-9][0-9]*H|[1-9][0-9]*M|[1-9][0-9]*S))$" },
        "op": { "enum": ["gte", "lte", "eq"] },
        "count": { "type": "integer", "minimum": 0, "maximum": 1000000 },
        "filters": {
          "type": "array", "minItems": 1, "maxItems": 5,
          "items": {
            "type": "object", "additionalProperties": false,
            "required": ["property", "op", "value"],
            "properties": {
              "property": { "type": "string", "pattern": "^[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*){0,3}$", "maxLength": 128 },
              "op": { "enum": ["eq", "neq", "gt", "gte", "lt", "lte", "exists"] },
              "value": { "type": ["string", "number", "boolean"], "maxLength": 1024 }
            },
            "allOf": [
              { "if": { "properties": { "op": { "const": "exists" } } }, "then": { "properties": { "value": { "type": "boolean" } } } },
              { "if": { "properties": { "op": { "enum": ["gt", "gte", "lt", "lte"] } } }, "then": { "properties": { "value": { "type": "number" } } } }
            ]
          }
        }
      }
    },
    "group": {
      "type": "object",
      "additionalProperties": false,
      "required": ["type", "children"],
      "properties": {
        "type": { "enum": ["and", "or"] },
        "children": { "type": "array", "minItems": 1, "items": { "$ref": "#" } }
      }
    },
    "not": {
      "type": "object",
      "additionalProperties": false,
      "required": ["type", "child"],
      "properties": {
        "type": { "const": "not" },
        "child": { "$ref": "#" }
      }
    }
  }
}
```

**Semantics**

| Node | Semantics |
|---|---|
| `attribute` | Resolve dotted path `attributes.<path>` (missing ⇒ `null`). `eq`: JSON equality (`null` equals `null`); `neq`: attribute exists and is not equal; `in`: value is an array of 1–100 scalars and attribute equals one; `gt`/`gte`/`lt`/`lte`: attribute and `value` must both be JSON numbers (non-numbers or missing ⇒ `false`); `exists`: `value` is boolean (`true` = attribute present and not `null`); `contains`: string substring (case-sensitive) for string attributes, or array element equality for array attributes. Missing attribute ⇒ `false` for all ops except `exists: false` (which is `true`). |
| `event` | Count the active user's events and events of profiles transitively merged into it with matching type and time in (now − window, now]. Apply all optional filters to the same event before counting. Compare the result with the threshold using `gte`, `lte` or `eq`. Exact zero also matches newly created profiles with no qualifying history. |
| `and` | All children true (empty not allowed). |
| `or` | Any child true. |
| `not` | Logical negation of the child (missing data inside the child is evaluated first per the rules above). |

**Limits** (enforced by validation; constants mirrored in `GET /v1/limits`):

| Limit | Value |
|---|---|
| Max depth (root = depth 1) | 8 |
| Max total nodes (predicates + groups) | 100 |
| Max children per `and`/`or` group | 20 |
| Max event predicates | 20 |
| Max attribute predicates | 50 |
| Max distinct event names referenced | 20 |
| Max `in` values | 100 |
| Max event window | Configured raw retention (default 30 days, maximum 90). The shortest window is `PT1S`. |
| Event property filters | Omit for all occurrences, otherwise 1–5. A property path has 1–4 parts and up to 128 bytes. A string literal may contain up to 1024 UTF-8 bytes. |
| Max attribute path segments | 4 |
| Max string literal length | 1,024 chars |

Event property filters use dotted object paths. Missing and JSON null values only satisfy `exists: false`. Equality and inequality compare JSON values without string conversion. Ordered comparisons require JSON numbers on both sides. The following leaf counts only high-value USD orders. A small USD order and a large EUR order cannot satisfy the criteria together.

```json
{"type":"event","event":"order_completed","op":"gte","count":2,"window":"P7D",
 "filters":[{"property":"currency","op":"eq","value":"USD"},{"property":"total","op":"gte","value":100}]}
```

**Example (required golden-path rule):**

```json
{
  "type": "and",
  "children": [
    { "type": "attribute", "attribute": "country", "op": "eq", "value": "TR" },
    { "type": "event", "event": "cart_item_added", "window": "P7D", "op": "gte", "count": 2 },
    {
      "type": "not",
      "child": { "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 1 }
    }
  ]
}
```

This reads: `country = TR AND cart_item_added >= 2 in P7D AND NOT order_completed in P30D`.

**Example (attribute operations):**

```json
{
  "type": "or",
  "children": [
    { "type": "attribute", "attribute": "plan", "op": "in", "value": ["pro", "enterprise"] },
    { "type": "attribute", "attribute": "utm_source", "op": "contains", "value": "newsletter" },
    { "type": "attribute", "attribute": "loyalty_tier", "op": "exists", "value": true }
  ]
}
```

### 7.2 SQL lowering (single indexed pass per dirty user)

Mandatory rule: **one indexed pass per dirty user per batch using `count(*) FILTER`, never one query per rule** (`FINAL-ACTION-PLAN.md` §1.4 D11). The worker claims a batch of `segment_dirty_users`, and for each user evaluates all affected dynamic segments from one pass over that user's events within the maximum window (≤ 90 days), driven by the index `events(user_id, occurred_at)`.

For the golden-path rule the lowering is:

```sql
SELECT
  coalesce(p.attributes ->> 'country', '') = 'TR'
  AND count(*) FILTER (
        WHERE e.type = 'cart_item_added'
          AND e.occurred_at >  $now - interval '7 days'
          AND e.occurred_at <= $now
      ) >= 2
  AND NOT (
      count(*) FILTER (
        WHERE e.type = 'order_completed'
          AND e.occurred_at >  $now - interval '30 days'
          AND e.occurred_at <= $now
      ) >= 1
  ) AS matched
FROM identity.profiles p
LEFT JOIN events.events e
 AND e.user_id = p.user_id
 AND e.occurred_at >  $now - interval '90 days'
 AND e.occurred_at <= $now
WHERE true
  AND p.user_id = $user_id
  AND p.erased_at IS NULL
GROUP BY p.user_id, p.attributes;
```

Attribute predicates are resolved from `p.attributes` (typed hot columns are materialized into the same JSONB view, §3.1). Absence and window-expiry are handled by a periodic sweep: the worker re-evaluates users whose membership depends on an event window or `not` clause when the window could expire, at least every 30 s (`OPENENGAGE_SEGMENT_SWEEP_INTERVAL`), so worst-case membership change ≤ 60 s. Incremental changes target p95 ≤ 5 s.

### 7.3 Rule validation errors

Invalid rules return `422 invalid_rule` with `errors[]` entries; each entry has `field` (JSON path into the rule), `code` (detail code below), `message`.

| Detail code | Condition |
|---|---|
| `rule_depth_exceeded` | Depth > 8 |
| `rule_node_limit_exceeded` | Total nodes > 100 |
| `rule_children_limit_exceeded` | Group children > 20 |
| `unknown_node_type` | `type` not in `attribute`, `event`, `and`, `or`, `not` |
| `unknown_attribute_operator` | `op` not in the attribute op list |
| `invalid_event_name` | `event` fails `^[a-z][a-z0-9_]{0,99}$` |
| `invalid_window` | `window` not a valid duration between `PT1S` and `P90D` |
| `invalid_count` | `count` negative, non-integer or > 1,000,000 |
| `invalid_value` | Missing/ill-typed `value` for the chosen op (e.g. `in` without array, `gt` without number) |
| `max_event_predicates_exceeded` | > 20 event predicates |
| `max_attribute_predicates_exceeded` | > 50 attribute predicates |
| `max_in_values_exceeded` | `in` array > 100 items |
| `unknown_field` | Extra key on a rule node (strict) |

### 7.4 Segment endpoints

#### 7.4.1 `POST /v1/segments`

| Property | Value |
|---|---|
| Purpose | Create a dynamic or static segment |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Insert `segments.segment_defs` (`rule_version = 1`), audit `segment.created`. Dynamic segments enqueue a durable reconcile job and start `membership_status=pending`. `kind=static` with no rule creates a legacy CSV list (`membership_origin=list`, `membership_status=ready`). `kind=static` with a valid rule creates a frozen snapshot target (`membership_origin=snapshot`, `membership_status=pending`, stored `rule=null`), persists the captured criteria in `segments.segment_snapshots.source_rule`, and enqueues a durable `segment.snapshot` job evaluated over all active profiles in bounded pages at one fixed snapshot; completion publishes membership/`ready`/`captured_at` atomically and emits no journey transitions |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `name` | string | **Yes** | — | 1–200 chars |
| `description` | string | No | `null` | ≤ 1,000 chars |
| `kind` | string | No | `dynamic` | `dynamic` \| `static` |
| `rule` | object | Required if `kind = "dynamic"`; optional capture criteria if `kind = "static"` | — | Rule IR v1 (§7.1); stored `rule` remains `null` for static targets, including rule-based captures |
| `idempotency_key` | string | No | `null` | Optional natural key; see Idempotency-Key header |

**Responses:** `201` Segment (§3.3) with `rule_version: 1`, `membership_origin`, `membership_status`, `captured_at`, `mode: "incremental"` (dynamic) or `"static"`, `freshness_slo` set. Static rule captures return pending/failed/ready in the additive metadata and never expose the capture rule as an active `rule`; `404`/`422 invalid_rule`; `422 invalid_payload`; `401/403/429/5xx` per §2.3.

```bash
curl -sS -X POST http://localhost:8080/v1/segments \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "High-intent TR cart abandoners",
    "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
    "kind": "dynamic",
    "rule": {
      "type": "and",
      "children": [
        { "type": "attribute", "attribute": "country", "op": "eq", "value": "TR" },
        { "type": "event", "event": "cart_item_added", "window": "P7D", "op": "gte", "count": 2 },
        { "type": "not", "child": { "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 1 } }
      ]
    }
  }'
```

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "name": "High-intent TR cart abandoners",
  "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
  "kind": "dynamic",
  "rule": {
    "type": "and",
    "children": [
      {
        "type": "attribute",
        "attribute": "country",
        "op": "eq",
        "value": "TR"
      },
      {
        "type": "event",
        "event": "cart_item_added",
        "window": "P7D",
        "op": "gte",
        "count": 2
      },
      {
        "type": "not",
        "child": {
          "type": "event",
          "event": "order_completed",
          "window": "P30D",
          "op": "gte",
          "count": 1
        }
      }
    ]
  },
  "rule_version": 1,
  "mode": "incremental",
  "freshness_slo": "5s",
  "status": "active",
  "member_count": 0,
  "evaluated_at": "2026-12-28T10:00:00Z",
  "reconciled_at": null,
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:00:00Z",
  "updated_at": "2026-12-28T10:00:00Z",
  "member_count_exact": true,
  "member_count_computed_at": "2026-12-28T10:00:00Z",
  "snapshot_of": null,
  "snapshot_rule_version": null,
  "last_run": null
}
```

#### 7.4.2 `GET /v1/segments`

| Property | Value |
|---|---|
| Purpose | List segments |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `kind` (optional `dynamic` \| `static`), `q` (optional case-insensitive substring on name) |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [Segment…], "next_cursor": … }`; `422 invalid_payload` (bad `kind`).

```bash
curl -sS "http://localhost:8080/v1/segments?limit=2&kind=dynamic" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
      "name": "High-intent TR cart abandoners",
      "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
      "kind": "dynamic",
      "status": "active",
      "rule": {
        "type": "and",
        "children": [
          { "type": "attribute", "attribute": "country", "op": "eq", "value": "TR" },
          { "type": "event", "event": "cart_item_added", "window": "P7D", "op": "gte", "count": 2 },
          { "type": "not", "child": { "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 1 } }
        ]
      },
      "rule_version": 3,
      "mode": "incremental",
      "member_count": 1240,
      "member_count_exact": true,
      "member_count_computed_at": "2026-12-28T10:00:00Z",
      "evaluated_at": "2026-12-28T10:00:00Z",
      "reconciled_at": "2026-12-28T09:00:00Z",
      "freshness_slo": "5s",
      "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
      "snapshot_of": null,
      "snapshot_rule_version": null,
      "last_run": null,
      "created_at": "2026-12-20T10:00:00Z",
      "updated_at": "2026-12-28T09:00:12Z"
    }
  ],
  "next_cursor": null
}
```

#### 7.4.3 `GET /v1/segments/{segment_id}`

| Property | Value |
|---|---|
| Purpose | Fetch one segment including freshness metadata |
| Auth scope | `read` |
| Path params | `segment_id` |
| Rate limit | 600 requests/min |

**Responses:** `200` Segment (§3.3); `404 segment_not_found`.

```bash
curl -sS http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "name": "High-intent TR cart abandoners",
  "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
  "kind": "dynamic",
  "rule": {
    "type": "and",
    "children": [
      {
        "type": "attribute",
        "attribute": "country",
        "op": "eq",
        "value": "TR"
      },
      {
        "type": "event",
        "event": "cart_item_added",
        "window": "P7D",
        "op": "gte",
        "count": 2
      },
      {
        "type": "not",
        "child": {
          "type": "event",
          "event": "order_completed",
          "window": "P30D",
          "op": "gte",
          "count": 1
        }
      }
    ]
  },
  "rule_version": 3,
  "mode": "incremental",
  "freshness_slo": "5s",
  "status": "active",
  "membership_origin": "dynamic",
  "membership_status": "ready",
  "captured_at": null,
  "membership_error": null,
  "member_count": 1240,
  "evaluated_at": "2026-12-28T10:00:00Z",
  "reconciled_at": "2026-12-28T09:00:00Z",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T10:00:00Z",
  "updated_at": "2026-12-28T09:00:12Z",
  "member_count_exact": true,
  "member_count_computed_at": "2026-12-28T10:00:00Z",
  "snapshot_of": null,
  "snapshot_rule_version": null,
  "last_run": {
    "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d1",
    "run_type": "reconcile",
    "status": "completed",
    "rule_version": 3,
    "users_evaluated": 1000000,
    "members_added": 12,
    "members_removed": 4,
    "member_count": 1240,
    "started_at": "2026-12-28T09:00:00Z",
    "completed_at": "2026-12-28T09:00:12Z",
    "error": null
  }
}
```

#### 7.4.4 `PATCH /v1/segments/{segment_id}`

| Property | Value |
|---|---|
| Purpose | Update name/description/rule; a rule change increments `rule_version` and triggers re-evaluation |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Update `segment_defs`; on rule change: `rule_version = rule_version + 1`, enqueue reconcile, audit `segment.updated` |

**Request body** (all optional, at least one required)

| Field | Type | Constraints |
|---|---|---|
| `name` | string | 1–200 chars |
| `description` | string \| null | ≤ 1,000 chars |
| `rule` | object | Only for `kind = "dynamic"`; Rule IR v1; for `static` → `422 invalid_payload` (field `rule`, message "static segments have no rule") |

**Responses:** `200` Segment; `404 segment_not_found`; `422 invalid_rule`; `422 invalid_payload`.

```bash
curl -sS -X PATCH http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
    "rule": {
      "type": "and",
      "children": [
        { "type": "attribute", "attribute": "country", "op": "eq", "value": "TR" },
        { "type": "event", "event": "cart_item_added", "window": "P7D", "op": "gte", "count": 2 },
        { "type": "not", "child": { "type": "event", "event": "order_completed", "window": "P30D", "op": "gte", "count": 1 } }
      ]
    }
  }'
```

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "name": "High-intent TR cart abandoners",
  "description": "Country TR, 2+ cart adds in 7d, no purchase in 30d",
  "kind": "dynamic",
  "rule": {
    "type": "and",
    "children": [
      {
        "type": "attribute",
        "attribute": "country",
        "op": "eq",
        "value": "TR"
      },
      {
        "type": "event",
        "event": "cart_item_added",
        "window": "P7D",
        "op": "gte",
        "count": 2
      },
      {
        "type": "not",
        "child": {
          "type": "event",
          "event": "order_completed",
          "window": "P30D",
          "op": "gte",
          "count": 1
        }
      }
    ]
  },
  "rule_version": 4,
  "mode": "incremental",
  "freshness_slo": "5s",
  "status": "active",
  "member_count": 1240,
  "evaluated_at": "2026-12-28T10:05:00Z",
  "reconciled_at": "2026-12-28T09:00:00Z",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T10:00:00Z",
  "updated_at": "2026-12-28T10:05:00Z",
  "member_count_exact": false,
  "member_count_computed_at": "2026-12-28T10:00:00Z",
  "snapshot_of": null,
  "snapshot_rule_version": null,
  "last_run": null
}
```

#### 7.4.5 `DELETE /v1/segments/{segment_id}`

| Property | Value |
|---|---|
| Purpose | Delete a segment (removes memberships; blocked while an active journey uses it) |
| Auth scope | `admin` |
| Rate limit | 60 requests/min |
| Side effects | Delete `segment_defs` + memberships; audit `segment.deleted` |

**Responses:** `204` (no body); `404 segment_not_found`; `409 segment_in_use` (active journey `segment_enter` trigger or scheduled trigger references the segment).

```bash
curl -sS -X DELETE http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" -i
```

```
HTTP/1.1 204 No Content
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5
X-RateLimit-Limit: 60
X-RateLimit-Remaining: 59
X-RateLimit-Reset: 1798452060
```

#### 7.4.6 `POST /v1/segments/preview` and `POST /v1/segments/{segment_id}/preview`

**Draft preview** requires the `read` scope and a valid `rule` on the path without an ID. A rule override on the saved path uses the same evaluator. Both read the first 500 active, non-erased profiles ordered by user ID and return at most `limit` matches (default 10, range 1–50). No segment or membership is written. `count` covers only `profiles_evaluated` and `count_exact` is false when another profile exists. The sample is deterministic and may be biased. Draft matches have no stored timestamp. Combining a rule and `estimate: true` returns 422.

```json
{
  "count": 1, "profiles_evaluated": 500, "count_exact": false,
  "estimate": false, "job_id": null,
  "sample": [{"user_id": "usr_123", "attributes": {"plan": "pro"}, "matched_at": null}]
}
```

**Saved membership preview** uses the following contract when the rule is omitted.

| Property | Value |
|---|---|
| Purpose | Return a bounded, strictly read-only sample of matching profiles and materialized membership count |
| Auth scope | `read` |
| Idempotency | Read-only for every role and every `estimate` value; never creates runs, jobs, membership, signals or outbound events |
| Rate limit | 60 requests/min |
| Latency target | p95 ≤ 3 s (sample via indexed `LIMIT`, count from materialized `segment_membership`) |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `limit` | integer | No | `10` | 1–50 |
| `estimate` | boolean | No | `false` | `false`: count from current materialized membership + sample; `true`: read-only materialized counter `segment_defs.member_count`; both return `job_id: null` |
| `rule` | object | No | `null` | Optional rule override for unsaved edits; must be valid Rule IR v1; combining rule + `estimate:true` is 422 |

**Responses:** `200`:

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "rule_version": 3,
  "mode": "incremental",
  "membership_origin": "dynamic",
  "membership_status": "ready",
  "captured_at": null,
  "evaluated_at": "2026-12-28T10:00:00Z",
  "reconciled_at": "2026-12-28T09:00:00Z",
  "freshness_slo": "5s",
  "count": 1240,
  "count_exact": true,
  "count_basis": "materialized_membership",
  "estimate": false,
  "job_id": null,
  "sample": [
    {
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "attributes": {
        "country": "TR",
        "plan": "pro",
        "cart_items": 2
      },
      "matched_at": "2026-12-28T10:00:00Z"
    }
  ]
}
```

**`estimate: true` behaviour:** the response is returned immediately with `count` from the materialized `segment_defs.member_count`, `count_exact = membership_status == "ready"`, `count_basis: "materialized_membership"`, `job_id: null` and `estimate: true`. It never queues work; rebuilding membership is the explicit admin reconcile endpoint. `sample` is still drawn from current materialized membership (bounded `LIMIT`). A count describes materialized membership at the displayed time, not live pipeline freshness.

**Errors:** `404 segment_not_found`; `422 invalid_rule`; `422 invalid_payload` (`limit` out of range or rule + estimate).

```bash
curl -sS -X POST http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/preview \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "limit": 10, "estimate": false }'
```

#### 7.4.7 `GET /v1/segments/{segment_id}/members`

| Property | Value |
|---|---|
| Purpose | List current members |
| Auth scope | `read` |
| Query params | `limit`, `cursor` |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [SegmentMembership…], "next_cursor": … }`; `404 segment_not_found`.

```bash
curl -sS "http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/members?limit=1" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "rule_version": 3,
      "source": "evaluator",
      "matched_at": "2026-12-28T09:59:55Z",
      "evaluated_at": "2026-12-28T09:59:55Z"
    }
  ],
  "next_cursor": null
}
```

#### 7.4.8 `POST /v1/segments/{segment_id}/members`

| Property | Value |
|---|---|
| Purpose | Upload static members as CSV (static segments only) |
| Auth scope | `admin` |
| Content-Type | `text/csv` only (else `415`) |
| Request size | ≤ 5,242,880 bytes; ≤ 100,000 data rows |
| Rate limit | 20 requests/min |
| Side effects | Classify profiles, insert accepted active identities (`source = "static_import"`), recount `member_count` from rows, and insert a `segment_runs` row (`run_type = "static_import"`) in one locked transaction; concurrent uploads serialize on the segment definition. Frozen `membership_origin=snapshot` targets are rejected |

**CSV format:** first line is a header row containing a `user_id` column. Extra columns are ignored. Each data row's `user_id` is trimmed of surrounding whitespace and must be a known, active (unmerged, non-erased) profile.

```
user_id
usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5
usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6
```

**Responses:** `202`:

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "received": 3,
  "accepted": 2,
  "duplicates": 0,
  "rejected": 1,
  "errors": [
    {
      "index": 2,
      "field": "user_id",
      "code": "profile_not_found",
      "message": "no profile exists for user_id 'usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c9'"
    }
  ]
}
```

**Errors:** `404 segment_not_found`; `422 segment_not_static`; `409 segment_frozen` (snapshot target is immutable); `422 invalid_payload` (missing `user_id` header, > 100,000 rows); `413 payload_too_large`; `415 unsupported_media_type`. Per-row errors use `errors[]` with `index` (0-based data row), `field`, `code` (`profile_not_found`, `user_erased`, `profile_merged`, `profile_not_active`, `duplicate_in_file`, `invalid_payload`), `message`.

```bash
curl -sS -X POST http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/members \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: text/csv" \
  --data-binary $'user_id\nusr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5\nusr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c6'
```

#### 7.4.9 `POST /v1/segments/{segment_id}/snapshot`

| Property | Value |
|---|---|
| Purpose | Copy a dynamic segment's current membership into a new static segment (replaces scheduled batch segments, which are `OUT_OF_SCOPE_V1`) |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 20 requests/min |
| Side effects | Insert a `segments.segment_snapshots` row (`segment_id`, `target_segment_id`, `rule_version`, `capture_kind='membership'`, status completed); create a separate frozen target static segment (`membership_origin="snapshot"`, `membership_status="ready"`, `captured_at` set); copy active, non-erased membership rows with `source = "snapshot"` and recount; transaction is serialized against erasure and canonical merge/unmerge, and source deletion preserves provenance. Never emits audience transitions |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `name` | string | No | `"<source name> snapshot <UTC timestamp>"` | 1–200 chars |

**Responses:** `201` new Segment object with `kind: "static"`, `mode: "static"`, `rule: null`, `membership_origin: "snapshot"`, `membership_status: "ready"`, `captured_at`, `snapshot_of`, `snapshot_rule_version`; `404 segment_not_found`; `409 segment_not_ready` when the dynamic source's current rule version has no completed evaluation/queued reconcile; `422 segment_not_dynamic` when the source is not dynamic. Source deletion after upgrade retains target provenance.

```bash
curl -sS -X POST http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/snapshot \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "name": "Cart abandoners snapshot 2026-12-28" }'
```

```json
{
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d4",
  "name": "Cart abandoners snapshot 2026-12-28",
  "description": null,
  "kind": "static",
  "rule": null,
  "rule_version": 1,
  "mode": "static",
  "freshness_slo": "5s",
  "status": "active",
  "membership_origin": "snapshot",
  "membership_status": "ready",
  "captured_at": "2026-12-28T10:30:00Z",
  "membership_error": null,
  "member_count": 1240,
  "evaluated_at": "2026-12-28T10:30:00Z",
  "reconciled_at": null,
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:30:00Z",
  "updated_at": "2026-12-28T10:30:00Z",
  "member_count_exact": true,
  "member_count_computed_at": "2026-12-28T10:30:00Z",
  "snapshot_of": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "snapshot_rule_version": 3,
  "last_run": null
}
```

#### 7.4.10 `POST /v1/segments/{segment_id}/reconcile`

| Property | Value |
|---|---|
| Purpose | Re-evaluate a dynamic segment's full membership against current data and set `reconciled_at`; static lists/snapshots are rejected with `409 segment_not_dynamic` |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported; multiple requests enqueue multiple runs, each fenced by rule version, monotonic input epoch and job lease |
| Rate limit | 20 requests/min |
| Side effects | Insert `segments.segment_runs` row (`kind: "reconcile"`), enqueue job, audit `segment.reconciled` |

**Responses:** `202`:

```json
{
  "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d1",
  "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
  "status": "queued"
}
```

Errors: `404 segment_not_found`.

```bash
curl -sS -X POST http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/reconcile \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" -d '{}'
```

#### 7.4.11 `POST /v1/segments/{segment_id}/export`

| Property | Value |
|---|---|
| Purpose | Start an async local-file CSV export of the current membership |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 20 requests/min |
| Side effects | Insert `analytics.export_jobs` row, enqueue export job, audit `segment.export.created` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `format` | string | No | `csv` | Only `csv` in v0.1 |

**Responses:** `202` ExportInfo with `kind: "segment_members"`:

```json
{
  "export_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "kind": "segment_members",
  "status": "queued",
  "params": {
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
    "format": "csv"
  },
  "row_count": null,
  "file_bytes": null,
  "content_type": "text/csv",
  "download_url": null,
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:35:00Z",
  "started_at": "2026-12-28T10:35:00Z",
  "completed_at": null,
  "expires_at": null,
  "error": null
}
```

The CSV file (served by `GET /v1/exports/{export_id}` with `Content-Type: text/csv`) has exactly this header and one row per member:

```
user_id,matched_at,source,rule_version
usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5,2026-12-28T09:59:55Z,evaluator,3
```

Errors: `404 segment_not_found`. Status is polled with `GET /v1/segments/{segment_id}/export/{export_id}` (same ExportInfo shape as §6.8, `kind: "segment_members"`).

```bash
curl -sS -X POST http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/export \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "format": "csv" }'
```

#### 7.4.12 `GET /v1/segments/{segment_id}/export/{export_id}`

| Property | Value |
|---|---|
| Purpose | Poll a segment export |
| Auth scope | `admin` |
| Responses | `200` ExportInfo (§3.15); `404 export_not_found` |

```bash
curl -sS http://localhost:8080/v1/segments/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7/export/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "export_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "kind": "segment_members",
  "status": "completed",
  "params": {
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
    "format": "csv"
  },
  "row_count": 1240,
  "file_bytes": 51234,
  "content_type": "text/csv",
  "download_url": "/v1/exports/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ce",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:35:00Z",
  "started_at": "2026-12-28T10:35:00Z",
  "completed_at": "2026-12-28T10:35:01Z",
  "expires_at": "2027-01-04T10:35:01Z",
  "error": null
}
```

---

## 8. Journeys

### 8.1 Definition schema (overview)

A Journey object (§3.5) is immutable per revision. `nodes` is an acyclic directed graph of typed nodes; `edges` connect node outcome labels. The runtime uses `journey_runs`, `journey_waiters` (PK `run_id, node_id`), `journey_signals`, `journey_goals` and `send_ledger` in Postgres.

### 8.2 Node types

Every node has:

| Field | Type | Required | Constraints |
|---|---|---|---|
| `id` | string | **Yes** | `^[a-z0-9_]{1,64}$`; unique within the journey |
| `type` | string | **Yes** | One of the ten types below |
| `name` | string | No | ≤ 200 chars; display label only |

| `type` | Fields | Required edge labels out | Behaviour |
|---|---|---|---|
| `wait_duration` | `duration`: ISO 8601 duration (e.g. `P1D`, `PT1H`); min `PT1S`, max `P90D` | `next` | Waiter with `due_at = clock_timestamp() + duration`; timer wake p95 ≤ 30 s after due. Exit conditions are evaluated while waiting |
| `wait_until_event` | `event`: snake_case event name (≤ 100); `timeout`: ISO 8601 duration (min `PT1S`, max `P90D`) | `matched`, `timeout` | Waiter indexed by `(event_type, user_id)`; event arrival resumes via `matched` (event-wait p95 ≤ 5 s); no event by `due_at` follows `timeout`. Exit conditions are evaluated while waiting |
| `condition` | `rule`: Rule IR v1 (§7.1) | `true`, `false` | Evaluates the rule against the profile/events at that moment |
| `ab_split` | `variants`: array of 2–4 `{ "key": string, "weight": integer }`; `key` `^[a-z][a-z0-9_]{0,31}$`, unique; exactly one `key` must be `"control"`; weights integers 1–99 summing to 100 | one per variant `key` | Deterministic bucket per run/node (§8.7); chosen key is stored in `journey_runs.context[<node_id>]` |
| `send_email` | `template_id`: string (must exist, `channel = "email"`) | `next` | Claims a `send_ledger` row through the delivery pipeline (`SendPolicyGate`); a blocked send is recorded with `status = "suppressed"` and `status_reason`, and the run continues. Sender comes from `delivery.templates.from_email`, else `OPENENGAGE_SES_FROM_EMAIL` |
| `send_sms` | `template_id`: string (must exist, `channel = "sms"`) | `next` | Same as `send_email` for channel `sms`; sender is `OPENENGAGE_TWILIO_FROM_NUMBER` |
| `webhook` | `destination_id`: string (must exist, `type = "webhook"`); `payload`: object (default `{}`, ≤ 32,768 bytes) | `next` | Enqueues an outbound delivery through `ActivationPolicyGate` (consent + suppression + erasure only; **no** frequency caps or quiet hours). String values in `payload` may use the Liquid subset (§9.2) |
| `update_attribute` | `attributes`: object with 1–50 keys matching `^[a-z][a-z0-9_]{0,63}$`; values are JSON scalars (string/number/boolean/null); string values may use Liquid variables | `next` | Merges keys into `identity.profiles.attributes` (overwrite existing keys) and marks the user dirty |
| `goal` | `goal`: string, must match a journey goal `name` in `goals` | `next` | Inserts a `journeys.journey_goals` row (`goal_key = goal`, `node_id = <node id>`) and sets the derived `goal_name` |
| `end` | `outcome`: `"completed"` (default) or `"exited"` | none | Terminal node. `completed` → run `completed`, emits `journey.completed`; `exited` → run `exited`, emits `journey.exited` |

Limits: `nodes` 1–50, `edges` 0–100, graph must be acyclic.

### 8.3 Edges

```json
{ "from": "wait_1", "to": "cond_still_has_cart", "label": "next" }
```

| Field | Type | Required | Constraints |
|---|---|---|---|
| `from` | string | **Yes** | Existing node id |
| `to` | string | **Yes** | Existing node id |
| `label` | string | **Yes** | One of the outgoing labels allowed for `from`'s node type (§8.2) |

Rules: `(from, label)` is unique (one edge per outcome); every non-`end` node has exactly one edge per required label; `end` nodes have no outgoing edges; all non-`end` nodes must be reachable from `entry_node_id`.

### 8.4 Triggers

| Trigger type | Definition | When a run starts |
|---|---|---|
| `event` | `{ "type": "event", "event": "cart_item_added" }` | An event with this `type` is ingested for a profile; `entry_conditions` (if present) must match |
| `segment_enter` | `{ "type": "segment_enter", "segment_id": "…" }` | A profile's membership changes from absent to present in the segment (segment must exist) |
| `api` | `{ "type": "api" }` | `POST /v1/journeys/{journey_id}/trigger` with a `user_id` |
| `scheduled` | `{ "type": "scheduled", "cron": "0 9 * * *", "timezone": "UTC", "segment_id": "…" }` | The 5-field cron ticks in the IANA timezone; starts runs for current members of `segment_id` (subject to re-entry policy) |

`entry_conditions` (optional Rule IR v1) is evaluated against the profile/events at entry; if it is false the trigger is skipped.

### 8.5 Re-entry, exits, goals and versioning

**Re-entry policy (`reentry_policy`, column `journeys.journey_defs.reentry_policy`):**

| Value | Semantics |
|---|---|
| `never` (default) | At most one run per (journey, user) ever |
| `after_completion` | May re-enter after the previous run reached `completed` or `exited`; at most one active run |
| `always` | May re-enter after any terminal state (including `cancelled`); at most one active run at a time (enforced by the unique active-run index) |

Automatic triggers that are blocked by the re-entry policy are recorded in `journey_signals` with status `failed` and `error = "reentry_blocked"` (no error to the client). `POST /v1/journeys/{journey_id}/trigger` returns `409 journey_reentry_blocked`.

**Exits while waiting (hard requirement):** `exit_conditions` (array of Rule IR v1 objects) are evaluated whenever the run is waiting (in `wait_duration` or `wait_until_event`) and a relevant event arrives or a dirty-user evaluation runs. Any match exits the run immediately (`status: "exited"`, `ended_at`, `end_reason = "exit_condition"`, emits `journey.exited`, target p95 ≤ 5 s). Precedence: when an event matches an in-flight `wait_until_event`, the wait resolves via its `matched` edge first; exit conditions are then evaluated only if the run is still waiting. Unsubscribe (§13.3) exits open runs with reason `unsubscribed`; `POST /v1/profiles/{user_id}/suppress` exits open runs with reason `suppressed` only when `cancel_open_runs: true` (otherwise the policy gate blocks future sends and the runs stay open).

**Goals:** `goals` is an array of `{ "name": string, "event": string, "window": ISO 8601 duration }`. A goal is recorded in `journeys.journey_goals` (`goal_key`, `node_id`, `event_type`, `event_id`, `occurred_at`) when (a) a matching event occurs within `window` after `journey_runs.started_at`, or (b) a `goal` node with `goal` equal to a goal name is reached. The derived `goal_name` is set on (b) and on (a) for the first matching goal.

**Versioning:** `POST /v1/journeys` creates `version: 1`, `status: "draft"`, `active_version: null`. `PUT /v1/journeys/{journey_id}` creates `version = latest + 1` as a draft revision; it never changes `active_version` and never alters already-running runs (each run keeps `journey_version`). `POST /activate` promotes the latest revision to `active_version` and sets `status: "active"`. Existing runs continue on their original version. `POST /pause` stops new entries (`status: "paused"`); open runs continue unless `cancel_open_runs: true`.

### 8.6 Validation rules and error codes

`POST /v1/journeys/{journey_id}/validate` validates the latest revision and returns HTTP `200` even when invalid (`valid: false`). `PUT` and `activate` return `422 invalid_journey` when validation has errors.

| Code | Condition |
|---|---|
| `journey_empty_nodes` | `nodes` empty |
| `journey_no_entry_node` | `entry_node_id` missing or not in `nodes` |
| `journey_cycle` | Graph contains a cycle |
| `journey_unreachable_node` | Node not reachable from `entry_node_id` |
| `journey_edge_invalid` | Edge references unknown node, unknown label for the node type, duplicate `(from,label)`, missing required label, or `end` has outgoing edge |
| `journey_invalid_duration` | `wait_duration.duration` or `wait_until_event.timeout` out of `[PT1S, P90D]` |
| `journey_invalid_ab_split` | Not 2–4 variants, duplicate keys, missing `control`, weight ≤ 0, weights not summing to 100 |
| `journey_template_missing` | `template_id` not found or channel mismatch |
| `journey_destination_missing` | `destination_id` not found |
| `journey_invalid_rule` | `entry_conditions`, `exit_conditions`, `condition.rule` fail Rule IR validation (errors carry the rule detail code) |
| `journey_invalid_goal` | `goal` node names a goal not in `goals`, or goal `event` invalid |
| `journey_trigger_invalid` | Unknown trigger type, missing `segment_id`, bad `cron` (must be 5 fields), invalid `timezone` |
| `journey_invalid_node` | Unknown node type, duplicate node id, missing required node field |
| `journey_invalid_reentry` | `reentry_policy` not one of `never`, `after_completion`, `always` |

Warnings (do not block activation): `journey_no_goal` (no goal node/goal defined), `journey_no_exit_condition` (no exit conditions defined).

### 8.7 A/B split deterministic hash

For `ab_split` node `node_id` in run `run_id` of journey `journey_id`:

```
input   = journey_id + ":" + run_id + ":" + node_id      (UTF-8, exact string)
h       = SHA-256(input)                                                   (32 bytes)
bucket  = big_endian_uint64(h[0:8]) mod 100                                 (0..99)
variants sorted ascending by key (byte-wise UTF-8)
cum = 0
for v in sorted variants:
    cum += v.weight
    if bucket < cum: return v.key
```

The selected key is stored in `journey_runs.context[node_id]` and is stable for the run (replayed/reclaimed jobs recompute the same value). Standard SHA-256 (`crypto/sha256` in Go, `crypto.createHash("sha256")` in Node). Example: `journey_id=0194…b4c8`, `run_id=0194…b4c9`, `node_id=split_email` with `control: 50`, `variant_a: 50` → bucket 0–49 selects `control`, 50–99 selects `variant_a`.

### 8.8 Complete example journey (10 nodes)

```json
{
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "trigger": {
    "type": "segment_enter",
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
  },
  "entry_conditions": null,
  "exit_conditions": [
    { "type": "event", "event": "order_completed", "window": "P7D", "op": "gte", "count": 1 }
  ],
  "reentry_policy": "after_completion",
  "goals": [
    { "name": "purchase", "event": "order_completed", "window": "P7D" }
  ],
  "entry_node_id": "wait_1",
  "nodes": [
    { "id": "wait_1", "type": "wait_duration", "name": "Wait 1 day", "duration": "P1D" },
    {
      "id": "cond_still_has_cart",
      "type": "condition",
      "name": "Still has cart items",
      "rule": { "type": "attribute", "attribute": "cart_items", "op": "gte", "value": 1 }
    },
    {
      "id": "split_email",
      "type": "ab_split",
      "name": "Email creative split",
      "variants": [
        { "key": "control", "weight": 50 },
        { "key": "variant_a", "weight": 50 }
      ]
    },
    {
      "id": "send_email_control",
      "type": "send_email",
      "name": "Send control email",
      "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca"
    },
    {
      "id": "send_email_variant",
      "type": "send_email",
      "name": "Send variant email",
      "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d5"
    },
    {
      "id": "wait_purchase",
      "type": "wait_until_event",
      "name": "Wait for purchase",
      "event": "order_completed",
      "timeout": "P2D"
    },
    { "id": "goal_purchase", "type": "goal", "name": "Purchase goal", "goal": "purchase" },
    { "id": "end_completed", "type": "end", "name": "Completed", "outcome": "completed" },
    { "id": "end_not_eligible", "type": "end", "name": "Not eligible", "outcome": "exited" },
    { "id": "end_timeout", "type": "end", "name": "No purchase", "outcome": "completed" }
  ],
  "edges": [
    { "from": "wait_1", "to": "cond_still_has_cart", "label": "next" },
    { "from": "cond_still_has_cart", "to": "split_email", "label": "true" },
    { "from": "cond_still_has_cart", "to": "end_not_eligible", "label": "false" },
    { "from": "split_email", "to": "send_email_control", "label": "control" },
    { "from": "split_email", "to": "send_email_variant", "label": "variant_a" },
    { "from": "send_email_control", "to": "wait_purchase", "label": "next" },
    { "from": "send_email_variant", "to": "wait_purchase", "label": "next" },
    { "from": "wait_purchase", "to": "goal_purchase", "label": "matched" },
    { "from": "wait_purchase", "to": "end_timeout", "label": "timeout" },
    { "from": "goal_purchase", "to": "end_completed", "label": "next" }
  ]
}
```

The `goal` node's `goal` property references the journey goal by name; the common `name` property is the display label only.

### 8.9 Journey endpoints

#### 8.9.1 `POST /v1/journeys`

| Property | Value |
|---|---|
| Purpose | Create a draft journey (version 1) |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Insert `journey_defs` + `journey_revisions` version 1; audit `journey.created` |

**Request body:** the definition fields of §8.8: `name` (required, 1–200), `description` (optional), `trigger` (required, §8.4), `entry_conditions` (optional rule), `exit_conditions` (optional array, default `[]`), `goals` (optional array, default `[]`), `reentry_policy` (optional, default `never`; `never` \| `after_completion` \| `always`), `entry_node_id` (required), `nodes` (required 1–50), `edges` (required 0–100).

**Responses:** `201` Journey (§3.5) with `status: "draft"`, `version: 1`, `active_version: null`; `422 invalid_journey` with `errors[]`; `422 invalid_payload`.

```bash
curl -sS -X POST http://localhost:8080/v1/journeys \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d @journey.json
```

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "status": "draft",
  "version": 1,
  "active_version": null,
  "reentry_policy": "after_completion",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-28T10:40:00Z",
  "updated_at": "2026-12-28T10:40:00Z",
  "trigger": {
    "type": "segment_enter",
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
  },
  "entry_conditions": null,
  "exit_conditions": [
    {
      "type": "event",
      "event": "order_completed",
      "window": "P7D",
      "op": "gte",
      "count": 1
    }
  ],
  "goals": [
    {
      "name": "purchase",
      "event": "order_completed",
      "window": "P7D"
    }
  ],
  "entry_node_id": "wait_1",
  "nodes": [],
  "edges": []
}
```

(`nodes` and `edges` are returned in full; abbreviated here for readability.)

#### 8.9.2 `GET /v1/journeys`

| Property | Value |
|---|---|
| Purpose | List journeys |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `status` (optional `draft` \| `active` \| `paused` \| `archived`) |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [Journey…], "next_cursor": … }`; `422 invalid_payload` (bad status).

```bash
curl -sS "http://localhost:8080/v1/journeys?limit=2&status=active" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
      "name": "Cart abandonment nudge",
      "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
      "status": "active",
      "version": 2,
      "active_version": 2,
      "reentry_policy": "after_completion",
      "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
      "created_at": "2026-12-20T11:00:00Z",
      "updated_at": "2026-12-28T09:00:00Z",
      "trigger": {
        "type": "segment_enter",
        "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
      },
      "entry_conditions": null,
      "exit_conditions": [
        {
          "type": "event",
          "event": "order_completed",
          "window": "P7D",
          "op": "gte",
          "count": 1
        }
      ],
      "goals": [
        {
          "name": "purchase",
          "event": "order_completed",
          "window": "P7D"
        }
      ],
      "entry_node_id": "wait_1",
      "nodes": [],
      "edges": []
    }
  ],
  "next_cursor": null
}
```

#### 8.9.3 `GET /v1/journeys/{journey_id}`

| Property | Value |
|---|---|
| Purpose | Fetch one journey (latest revision, including draft changes) |
| Auth scope | `read` |
| Path params | `journey_id` |
| Rate limit | 600 requests/min |

**Responses:** `200` Journey (§3.5); `404 journey_not_found`.

```bash
curl -sS http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "status": "active",
  "version": 2,
  "active_version": 2,
  "reentry_policy": "after_completion",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T11:00:00Z",
  "updated_at": "2026-12-28T09:00:00Z",
  "trigger": {
    "type": "segment_enter",
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
  },
  "entry_conditions": null,
  "exit_conditions": [
    {
      "type": "event",
      "event": "order_completed",
      "window": "P7D",
      "op": "gte",
      "count": 1
    }
  ],
  "goals": [
    {
      "name": "purchase",
      "event": "order_completed",
      "window": "P7D"
    }
  ],
  "entry_node_id": "wait_1",
  "nodes": [],
  "edges": []
}
```

#### 8.9.4 `PUT /v1/journeys/{journey_id}`

| Property | Value |
|---|---|
| Purpose | Replace the journey definition with a new draft revision (`version + 1`) without touching the active version |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Insert `journey_revisions(version = latest + 1)`; audit `journey.updated`; existing runs keep their `journey_version` |

**Request body:** same fields as `POST /v1/journeys` (all required as in creation). **Responses:** `200` Journey with incremented `version`; `404 journey_not_found`; `422 invalid_journey` with `errors[]`; `413 payload_too_large`.

```bash
curl -sS -X PUT http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d @journey-v2.json
```

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "status": "active",
  "version": 3,
  "active_version": 2,
  "reentry_policy": "after_completion",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T11:00:00Z",
  "updated_at": "2026-12-28T10:45:00Z",
  "trigger": {
    "type": "segment_enter",
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
  },
  "entry_conditions": null,
  "exit_conditions": [
    {
      "type": "event",
      "event": "order_completed",
      "window": "P7D",
      "op": "gte",
      "count": 1
    }
  ],
  "goals": [
    {
      "name": "purchase",
      "event": "order_completed",
      "window": "P7D"
    }
  ],
  "entry_node_id": "wait_1",
  "nodes": [],
  "edges": []
}
```

#### 8.9.5 `POST /v1/journeys/{journey_id}/validate`

| Property | Value |
|---|---|
| Purpose | Validate the latest revision and return structured errors and warnings (no persistence) |
| Auth scope | `read` |
| Idempotency | Read-only |
| Rate limit | 120 requests/min |

**Request body:** none (or `{}`). **Responses:** `200`:

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "version": 3,
  "valid": false,
  "errors": [
    {
      "field": "nodes[2].rule",
      "code": "journey_invalid_rule",
      "message": "window must be an ISO-8601 duration between P1D and P90D"
    }
  ],
  "warnings": [
    {
      "field": "goals",
      "code": "journey_no_goal",
      "message": "journey has no goal definition"
    }
  ]
}
```

`404 journey_not_found` if the journey does not exist.

```bash
curl -sS -X POST http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8/validate \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" -d '{}'
```

#### 8.9.6 `POST /v1/journeys/{journey_id}/activate`

| Property | Value |
|---|---|
| Purpose | Validate and promote the latest revision to `active_version` (also resumes a paused journey) |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported; activating an already-active same version returns `200` unchanged |
| Rate limit | 60 requests/min |
| Side effects | Set `journey_defs.status = "active"` and `active_version`; set the promoted revision `status = "active"`; audit `journey.activated` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `version` | integer | No | latest `version` | Must be an existing revision; activating an older revision is allowed if valid |

**Responses:** `200` Journey with `status: "active"`; `404 journey_not_found`; `422 invalid_journey` (with validation `errors[]`).

```bash
curl -sS -X POST http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8/activate \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "version": 3 }'
```

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "status": "active",
  "version": 3,
  "active_version": 3,
  "reentry_policy": "after_completion",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T11:00:00Z",
  "updated_at": "2026-12-28T10:50:00Z",
  "trigger": {
    "type": "segment_enter",
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
  },
  "entry_conditions": null,
  "exit_conditions": [
    {
      "type": "event",
      "event": "order_completed",
      "window": "P7D",
      "op": "gte",
      "count": 1
    }
  ],
  "goals": [
    {
      "name": "purchase",
      "event": "order_completed",
      "window": "P7D"
    }
  ],
  "entry_node_id": "wait_1",
  "nodes": [],
  "edges": []
}
```

#### 8.9.7 `POST /v1/journeys/{journey_id}/pause`

| Property | Value |
|---|---|
| Purpose | Stop new entries to a journey |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported; pausing a paused journey returns `200` unchanged |
| Rate limit | 60 requests/min |
| Side effects | Set `journey_defs.status = "paused"`; audit `journey.paused`; optionally cancel open runs |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `cancel_open_runs` | boolean | No | `false` | If `true`, open runs are set to `cancelled` with reason `journey_paused` |

**Responses:** `200` Journey with `status: "paused"`; `404 journey_not_found`; `409 journey_not_active` (journey is still `draft`).

```bash
curl -sS -X POST http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8/pause \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "cancel_open_runs": false }'
```

```json
{
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "name": "Cart abandonment nudge",
  "description": "Wait 1 day, branch A/B email, wait for purchase, exit on purchase",
  "status": "paused",
  "version": 3,
  "active_version": 3,
  "reentry_policy": "after_completion",
  "created_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "created_at": "2026-12-20T11:00:00Z",
  "updated_at": "2026-12-28T10:55:00Z",
  "trigger": {
    "type": "segment_enter",
    "segment_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7"
  },
  "entry_conditions": null,
  "exit_conditions": [
    {
      "type": "event",
      "event": "order_completed",
      "window": "P7D",
      "op": "gte",
      "count": 1
    }
  ],
  "goals": [
    {
      "name": "purchase",
      "event": "order_completed",
      "window": "P7D"
    }
  ],
  "entry_node_id": "wait_1",
  "nodes": [],
  "edges": []
}
```

#### 8.9.8 `POST /v1/journeys/{journey_id}/trigger`

| Property | Value |
|---|---|
| Purpose | Start a run for a user on an active `api`-triggered journey |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 600 requests/min |
| Side effects | Insert `journey_runs` row, evaluate entry conditions, start execution at `entry_node_id`, audit `journey.triggered` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `user_id` | string | **Yes** | — | Must exist and not be erased |
| `data` | object | No | `{}` | Available to templates as `data.*` |

**Responses:** `202` JourneyRun (§3.6); `404 journey_not_found`; `404 profile_not_found`; `410 user_erased`; `409 journey_not_active`; `409 journey_trigger_mismatch` (trigger is not `api`); `409 journey_reentry_blocked`.

```bash
curl -sS -X POST http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8/trigger \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "data": { "campaign": "reactivation" }
  }'
```

```json
{
  "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "journey_version": 3,
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "entry_epoch": 1,
  "status": "running",
  "current_node_id": "wait_1",
  "context": {
    "trigger_type": "api"
  },
  "started_at": "2026-12-28T11:00:00Z",
  "ended_at": null,
  "end_reason": null,
  "updated_at": "2026-12-28T11:00:00Z",
  "waiting_on": null,
  "goal_name": null
}
```

#### 8.9.9 `GET /v1/journeys/{journey_id}/runs`

| Property | Value |
|---|---|
| Purpose | List runs of a journey |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `status` (optional), `user_id` (optional) |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [JourneyRun…], "next_cursor": … }`; `404 journey_not_found`.

```bash
curl -sS "http://localhost:8080/v1/journeys/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8/runs?limit=2&status=waiting" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
      "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
      "journey_version": 3,
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "entry_epoch": 1,
      "status": "waiting",
      "current_node_id": "wait_purchase",
      "context": {
        "split_email": "variant_a",
        "trigger_type": "segment_enter"
      },
      "started_at": "2026-12-28T09:00:00Z",
      "ended_at": null,
      "end_reason": null,
      "updated_at": "2026-12-28T09:00:05Z",
      "waiting_on": {
        "node_id": "wait_purchase",
        "wait_type": "event",
        "event_type": "order_completed",
        "due_at": "2026-12-30T09:00:05Z"
      },
      "goal_name": null
    }
  ],
  "next_cursor": null
}
```

#### 8.9.10 `GET /v1/journey-runs/{run_id}`

| Property | Value |
|---|---|
| Purpose | Fetch one run (state viewer) |
| Auth scope | `read` |
| Path params | `run_id` |
| Rate limit | 600 requests/min |

**Responses:** `200` JourneyRun (§3.6); `404 journey_run_not_found`.

```bash
curl -sS http://localhost:8080/v1/journey-runs/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9 \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "journey_version": 3,
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "entry_epoch": 1,
  "status": "completed",
  "current_node_id": "end_completed",
  "context": {
    "split_email": "variant_a",
    "trigger_type": "segment_enter"
  },
  "started_at": "2026-12-28T09:00:00Z",
  "ended_at": "2026-12-30T09:10:00Z",
  "end_reason": "completed",
  "updated_at": "2026-12-30T09:10:00Z",
  "waiting_on": null,
  "goal_name": "purchase"
}
```

#### 8.9.11 `POST /v1/journey-runs/{run_id}/cancel`

| Property | Value |
|---|---|
| Purpose | Cancel an open run |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 120 requests/min |
| Side effects | Set `journey_runs.status = "cancelled"`, cancel waiters, audit `journey_run.cancelled` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `reason` | string | No | `null` | ≤ 500 chars |

**Responses:** `200` JourneyRun with `status: "cancelled"`; `404 journey_run_not_found`; `409 run_not_cancellable` (run already `completed`, `exited`, `cancelled` or `failed`).

```bash
curl -sS -X POST http://localhost:8080/v1/journey-runs/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9/cancel \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "reason": "operator cancelled" }'
```

```json
{
  "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
  "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
  "journey_version": 3,
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "entry_epoch": 1,
  "status": "cancelled",
  "current_node_id": "wait_purchase",
  "context": {
    "split_email": "variant_a",
    "trigger_type": "segment_enter"
  },
  "started_at": "2026-12-28T09:00:00Z",
  "ended_at": "2026-12-28T11:10:00Z",
  "end_reason": "cancelled",
  "updated_at": "2026-12-28T11:10:00Z",
  "waiting_on": null,
  "goal_name": null
}
```

---

## 9. Templates and messages

### 9.1 Deterministic message identity

| Send origin | `message_id` | `idempotency_key` |
|---|---|---|
| Journey node | `hex(SHA-256(UTF8(run_id + ":" + node_id + ":" + decimal(journey_version))))` — 64 lowercase hex | `journey:<run_id>:<node_id>:<journey_version>` |
| API send (`POST /v1/messages/send`) | `hex(SHA-256(UTF8("api:" + K)))` where `K` is the `Idempotency-Key` header value, or `"auto_" + uuidv7` if the header is absent | `api:<K>` |

These formulas and the prefix conventions match the `delivery.send_ledger` header comment in `02-database-schema.sql` (journey `message_id` over `run_id:node_id:journey_version`; API `message_id` over `api:<client_idempotency_key>`; `idempotency_key` prefixed by origin). `delivery.send_ledger.idempotency_key` has a UNIQUE constraint and `message_id` is the primary key. The ledger row is created in the same transaction as the journey transition (or the API send request), and the provider call happens outside the transaction. The state machine is defined in §3.7.

### 9.2 Minimal Liquid subset (template engine)

Templates are rendered in-process by the `TemplateRenderer` port. The semantics follow LiquidJS (`Context7 /websites/liquidjs`, https://liquidjs.com/filters/overview, https://liquidjs.com/tags/if, https://liquidjs.com/tags/for, https://liquidjs.com/filters/default), limited to exactly this subset:

| Feature | Supported syntax |
|---|---|
| Output | `{{ path.to.value }}` and `{{ value \| filter: arg }}` |
| Conditionals | `{% if cond %} … {% elsif cond %} … {% else %} … {% endif %}` |
| Loops | `{% for item in list %} … {% else %} … {% endfor %}` with `forloop.first`, `forloop.last`, `forloop.index`, `forloop.index0`, `forloop.length` |
| Assignment | `{% assign name = expr %}` |
| Capture | `{% capture name %} … {% endcapture %}` |
| Comparison operators | `==`, `!=`, `>`, `<`, `>=`, `<=` |
| Logical operators | `and`, `or`, `contains` |
| Filters (exact list) | `default`, `upcase`, `downcase`, `capitalize`, `strip`, `escape`, `size`, `first`, `last`, `join`, `split`, `slice`, `replace`, `truncate`, `truncatewords`, `plus`, `minus`, `times`, `divided_by`, `date`, `json` |
| Literals | strings (`'…'` / `"…"`), numbers, `true`, `false`, `nil`/`null` |

**Template context**

| Variable | Value |
|---|---|
| `profile.user_id` | Canonical user id |
| `profile.email`, `profile.phone` | Latest `email`/`phone` identifiers (null if absent) |
| `profile.attributes.<key>` | Profile attributes (§3.1) |
| `event.event_id`, `event.type`, `event.occurred_at`, `event.properties.<key>` | Triggering event (null for non-event triggers) |
| `journey.journey_id`, `journey.name`, `journey.version` | Journey metadata |
| `run.run_id`, `run.entry_epoch` | Run metadata |
| `vars.<key>` | Run variables (e.g. AB variant) |
| `data.<key>` | API trigger / API send `data` payload |
| `now` | Current server time, RFC 3339 UTC |
| `unsubscribe_url` | Absolute signed URL for email unsubscribe (§13.3); only present for email templates |

**Limits and safety**

| Limit | Value | On violation |
|---|---|---|
| Template body size | 512,000 bytes | `422 invalid_template` |
| Loop iterations per render | 10,000 | Render error → ledger `failed`, `status_reason: "template_render_error"` |
| Render time | 500 ms | Same |
| Nesting depth | 10 | `422 invalid_template` |
| Rendered output | 1,048,576 bytes | Render error → ledger `failed`, `status_reason: "template_render_error"` |
| Unknown tag/filter/syntax | — | `422 invalid_template` with `errors[]` naming the token |

For `channel = "email"`, `body` is HTML and output is HTML-escaped by default for `{{ }}`; the `escape` filter is idempotent (`escape_once` semantics). For `channel = "sms"` and for `subject`, output is plain text and is not escaped unless `escape` is used. CR/LF are stripped from `subject` and header values before the provider call.

Email sends add the headers `List-Unsubscribe: <{{unsubscribe_url}}>` and `List-Unsubscribe-Post: List-Unsubscribe=One-Click` (RFC 8058 one-click: Context7 `/websites/rfc-editor_rfc`, https://www.rfc-editor.org/rfc/rfc8058.html; header definitions RFC 2369/8058).

### 9.3 Template endpoints

#### 9.3.1 `POST /v1/templates`

| Property | Value |
|---|---|
| Purpose | Create an email or SMS template |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Insert `delivery.templates`; audit `template.created` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `name` | string | **Yes** | — | 1–200 chars |
| `channel` | string | **Yes** | — | `email` \| `sms` |
| `subject` | string | Required for email | `null` | 1–500 chars; must be absent/null for `sms` |
| `body` | string | **Yes** | — | ≤ 512,000 bytes. Email: HTML body (Liquid subset). SMS: text, ≤ 1,600 chars |
| `from_email` | string | No | `null` | Email only; overrides `OPENENGAGE_SES_FROM_EMAIL` |
| `from_name` | string | No | `null` | Email only |
| `reply_to` | string | No | `null` | Email only |

**Responses:** `201` Template (§3.8); `422 invalid_template` (unknown tag/filter, syntax error, size); `422 invalid_payload` (field constraint); `401/403/429/5xx` per §2.3.

```bash
curl -sS -X POST http://localhost:8080/v1/templates \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Cart reminder A",
    "channel": "email",
    "subject": "You left items in your cart",
    "body": "<p>Hi {{ profile.attributes.country | default: \"there\" }},</p><p>Your cart is waiting.</p>"
  }'
```

```json
{
  "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
  "name": "Cart reminder A",
  "channel": "email",
  "version": 1,
  "status": "active",
  "subject": "You left items in your cart",
  "body": "<p>Hi {{ profile.attributes.country | default: \"there\" }},</p><p>Your cart is waiting.</p>",
  "from_email": null,
  "from_name": null,
  "reply_to": null,
  "created_at": "2026-12-28T10:40:00Z",
  "updated_at": "2026-12-28T10:40:00Z"
}
```

#### 9.3.2 `GET /v1/templates`

| Property | Value |
|---|---|
| Purpose | List templates |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `channel` (`email` \| `sms`, optional) |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [Template…], "next_cursor": … }`.

```bash
curl -sS "http://localhost:8080/v1/templates?channel=email&limit=2" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
      "name": "Cart reminder A",
      "channel": "email",
      "version": 1,
      "status": "active",
      "subject": "You left items in your cart",
      "body": "<p>Hi {{ profile.attributes.country | default: \"there\" }},</p><p>Your cart is waiting.</p>",
      "from_email": null,
      "from_name": null,
      "reply_to": null,
      "created_at": "2026-12-28T10:40:00Z",
      "updated_at": "2026-12-28T10:40:00Z"
    }
  ],
  "next_cursor": null
}
```

#### 9.3.3 `GET /v1/templates/{template_id}`

| Property | Value |
|---|---|
| Purpose | Fetch one template |
| Auth scope | `read` |
| Path params | `template_id` |
| Rate limit | 600 requests/min |

**Responses:** `200` Template (§3.8); `404 template_not_found`.

```bash
curl -sS http://localhost:8080/v1/templates/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
  "name": "Cart reminder A",
  "channel": "email",
  "version": 1,
  "status": "active",
  "subject": "You left items in your cart",
  "body": "<p>Hi {{ profile.attributes.country | default: \"there\" }},</p><p>Your cart is waiting.</p>",
  "from_email": null,
  "from_name": null,
  "reply_to": null,
  "created_at": "2026-12-28T10:40:00Z",
  "updated_at": "2026-12-28T10:40:00Z"
}
```

#### 9.3.4 `POST /v1/templates/{template_id}/preview`

| Property | Value |
|---|---|
| Purpose | Render the template with a profile and data without sending |
| Auth scope | `read` |
| Path params | `template_id` |
| Idempotency | Read-only |
| Rate limit | 120 requests/min |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `user_id` | string | No | `null` | Loads the profile into `profile` and `vars` defaults; `404 profile_not_found` / `410 user_erased` if invalid |
| `profile` | object | No | `{}` | Inline profile object used when `user_id` is omitted |
| `data` | object | No | `{}` | Available as `data.*` |
| `event` | object | No | `null` | Available as `event.*` |
| `vars` | object | No | `{}` | Available as `vars.*` |

**Responses:** `200`:

```json
{
  "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
  "channel": "email",
  "subject": "You left items in your cart",
  "body": "<p>Hi TR,</p><p>Your cart is waiting.</p>",
  "missing_variables": []
}
```

**Errors:** `404 template_not_found`; `422 invalid_template` (render error, limit exceeded).
`missing_variables` lists referenced paths that resolved to `null`/missing (e.g. `["profile.attributes.first_name"]`).

```bash
curl -sS -X POST http://localhost:8080/v1/templates/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca/preview \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "data": { "code": "SAVE10" } }'
```

### 9.4 Policy gates and message sending

**`SendPolicyGate.Authorize`** runs inside the send-claim transaction (journeys and API sends), in this exact order:

| Step | Check | On block |
|---|---|---|
| 1 | Suppression (`delivery.suppressions` for the user/channel, not expired; a suppression request with `channel: "all"` writes one row per `email`/`sms`/`webhook`) | Ledger `status = "suppressed"`, `status_reason = "suppressed"` |
| 2 | Consent (§6.10): `marketing` requires latest `(channel, marketing) = granted`; `transactional` allowed unless latest is `denied`/`revoked` | Ledger `status = "suppressed"`, `status_reason = "consent_required"` |
| 3 | Global cross-journey cap across channels | Ledger `status = "suppressed"`, `status_reason = "frequency_cap_global"` (or reschedule if `next_allowed_at` is within the quiet-hours hold window) |
| 4 | Per-channel cap | Ledger `status = "suppressed"`, `status_reason = "frequency_cap_channel"` |
| 5 | Quiet hours: hold and reschedule to the next allowed time + jitter (0–30 min), then re-check at send time | Ledger `scheduled_at` set, `status = "queued"`; if no allowed time exists within 24 h, `status = "suppressed"`, `status_reason = "quiet_hours_hold"` |
| 6 | Provider 429 / `Retry-After` | Retry the delivery job after `Retry-After` (capped at 1 h); ledger stays `queued`/`sending` per state machine; `status_reason = "provider_rate_limited"` recorded on final failure |

Caps and quiet hours are configured in `app.settings` (no v0.1 API to change them; CLI/SQL only) and are **never applied** to webhook/destination jobs (`ActivationPolicyGate`, §10). Defaults:

| `app.settings` key | Default |
|---|---|
| `delivery.caps.global` | `{ "max": 5, "window": "P1D" }` |
| `delivery.caps.channel.email` | `{ "max": 5, "window": "P1D" }` |
| `delivery.caps.channel.sms` | `{ "max": 2, "window": "P1D" }` |
| `delivery.quiet_hours` | `{ "timezone": "UTC", "start": "22:00", "end": "08:00", "jitter_seconds": 1800 }` |
| `delivery.counter_shards` | `10` (10–100) |

Counters live in `app.usage_counters` (`counter_key`, `bucket_kind` `1s`/`1m`/`1h`, `bucket_start`, `shard`, `value`; hot keys sharded 10–100 rows; atomic `INSERT … ON CONFLICT DO UPDATE`). The policy gate target is p95 ≤ 100 ms at the envelope.

### 9.5 Message endpoints

#### 9.5.1 `POST /v1/messages/send`

| Property | Value |
|---|---|
| Purpose | Send a templated email or SMS to an existing profile through the ledger and policy gate |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` header; same key + same body returns the same ledger record with `Idempotent-Replayed: true`; different body → `409 idempotency_key_conflict` |
| Rate limit | 300 requests/min |
| Side effects | Insert `delivery.send_ledger` row (`status = "queued"`), enqueue `delivery.send` job, update `app.usage_counters` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `user_id` | string | **Yes** | — | Must exist and not be erased |
| `template_id` | string | **Yes** | — | Must exist and `template.channel == channel` |
| `channel` | string | **Yes** | — | `email` \| `sms` |
| `data` | object | No | `{}` | Available to the template as `data.*` |

**Responses:** `202` SendLedgerRecord (§3.7) with `status: "queued"` (or `"suppressed"` with `status_reason: "frequency_cap_global" | "frequency_cap_channel" | "quiet_hours_hold"` if the gate decided in the same transaction; `scheduled_at` is set when quiet hours hold the send). Errors: `404 profile_not_found`; `404 template_not_found`; `410 user_erased`; `422 invalid_payload` (channel mismatch, bad field); `422 consent_required`; `422 recipient_suppressed`; `409 idempotency_key_conflict`.

```bash
curl -sS -X POST http://localhost:8080/v1/messages/send \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: api-send-0001" \
  -d '{
    "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
    "channel": "email",
    "data": { "code": "SAVE10" }
  }'
```

```json
{
  "message_id": "3f5c8e0a1b2d4c6e8f0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3e4f5a6",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "channel": "email",
  "origin": "api",
  "idempotency_key": "api:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5:api-send-0001",
  "journey_id": null,
  "run_id": null,
  "node_id": null,
  "journey_version": null,
  "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
  "recipient_hash": "9f2c7d1a3b5e7f9012a4c6e8b0d2f4a6c8e0b2d4f6a8c0e2b4d6f8a0c2e4b6d8",
  "provider": "ses",
  "provider_message_id": null,
  "status": "queued",
  "status_reason": null,
  "attempts": 0,
  "scheduled_at": null,
  "sent_at": null,
  "accepted_at": null,
  "delivered_at": null,
  "opened_at": null,
  "clicked_at": null,
  "bounced_at": null,
  "failed_at": null,
  "suppressed_at": null,
  "reconciled_at": null,
  "metadata": {},
  "created_at": "2026-12-28T11:00:00Z",
  "updated_at": "2026-12-28T11:00:00Z"
}
```

**Email provider call (SES):** the worker calls Amazon SES v2 `SendEmail` (`POST /v2/email/outbound-emails`, JSON body `FromEmailAddress`, `Destination.ToAddresses`, `Content.Simple.Subject/Body`, `ConfigurationSetName`, `EmailTags`) — Context7 `/websites/aws_amazon_ses`, https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html. The returned `MessageId` is stored in `send_ledger.provider_message_id`.

**SMS provider call (Twilio):** the worker calls `POST https://api.twilio.com/2010-04-01/Accounts/{AccountSid}/Messages.json` with `application/x-www-form-urlencoded` (`From`, `To`, `Body`, `StatusCallback`) and Basic auth — Context7 `/websites/twilio`, https://www.twilio.com/docs/messaging/api/message-resource. The returned `sid` is stored in `send_ledger.provider_message_id`.

#### 9.5.2 `GET /v1/messages`

| Property | Value |
|---|---|
| Purpose | List send-ledger records (send log) |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `user_id`, `journey_id`, `run_id`, `status`, `channel` |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [SendLedgerRecord…], "next_cursor": … }`; `422 invalid_payload` (bad state/channel).

```bash
curl -sS "http://localhost:8080/v1/messages?user_id=usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5&limit=2" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "message_id": "3f5c8e0a1b2d4c6e8f0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3e4f5a6",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "channel": "email",
      "origin": "api",
      "idempotency_key": "api:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5:api-send-0001",
      "journey_id": null,
      "run_id": null,
      "node_id": null,
      "journey_version": null,
      "template_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4ca",
      "recipient_hash": "9f2c7d1a3b5e7f9012a4c6e8b0d2f4a6c8e0b2d4f6a8c0e2b4d6f8a0c2e4b6d8",
      "provider": "ses",
      "provider_message_id": "0100018b-8f2c-4f1e-9c0a-EXAMPLE000001-000000",
      "status": "delivered",
      "status_reason": null,
      "attempts": 1,
      "scheduled_at": null,
      "sent_at": "2026-12-28T11:00:01Z",
      "accepted_at": "2026-12-28T11:00:01Z",
      "delivered_at": "2026-12-28T11:00:03Z",
      "opened_at": null,
      "clicked_at": null,
      "bounced_at": null,
      "failed_at": null,
      "suppressed_at": null,
      "reconciled_at": null,
      "metadata": {},
      "created_at": "2026-12-28T11:00:00Z",
      "updated_at": "2026-12-28T11:00:03Z"
    }
  ],
  "next_cursor": null
}
```

---

## 10. Destinations, outbound webhooks, DLQ and replay

### 10.1 Destination endpoints

Destination objects are `delivery.destinations` rows (§3.9). URL validation follows `04-security-and-reliability.md` §7 (SSRF-safe validation: HTTPS only unless `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=true` for loopback, private/link-local/metadata/denied ranges rejected, redirects followed up to 3 hops with per-hop SSRF re-validation, DNS re-validated at delivery).

#### 10.1.1 `POST /v1/destinations`

| Property | Value |
|---|---|
| Purpose | Create a signed webhook destination |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Insert `delivery.destinations`; audit `destination.created` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `name` | string | **Yes** | — | 1–200 chars |
| `type` | string | No | `webhook` | Only `webhook` in v0.1 |
| `endpoint_url` | string | **Yes** | — | `https://` URL (SSRF-safe validation; `http://` allowed only when `OPENENGAGE_ALLOW_INSECURE_WEBHOOKS=true` and host is loopback) |
| `event_types` | array of string | **Yes** | — | 1–9 entries, subset of the nine event types in §10.2. (The DB allows an empty array to mean "all nine"; the API requires an explicit non-empty subset.) |
| `signing_secret` | string | No | generated | 32–128 visible ASCII chars; if omitted the server generates `whsec_` + base64url(32 random bytes). Returned **once** on create |
| `concurrency_limit` | integer | No | `5` | 1–100 |
| `timeout_ms` | integer | No | `5000` | 100–60,000 |
| `max_attempts` | integer | No | `8` | 1–50 |

**Responses:** `201` Destination (§3.9) **plus** `"signing_secret": "whsec_5b9e2f7a1c3d4e6f8091a2b3c4d5e6f7"` (full secret, only here); `422 destination_url_blocked` (SSRF policy; `errors[].code` is the SSRF reason such as `private_address`, `link_local_address`, `loopback_address`, `hostname_blocked`, `scheme_not_allowed`, `port_not_allowed`, `userinfo_not_allowed`, `egress_not_allowlisted`, `dns_resolution_failed`); `422 invalid_payload` (unknown event type, bad concurrency/timeout/attempts); `403 insufficient_scope`.

```bash
curl -sS -X POST http://localhost:8080/v1/destinations \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Ops webhook",
    "type": "webhook",
    "endpoint_url": "https://hooks.example.com/openengage",
    "event_types": ["journey.entered", "journey.completed", "message.delivered"],
    "concurrency_limit": 5,
    "timeout_ms": 5000,
    "max_attempts": 8
  }'
```

```json
{
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "name": "Ops webhook",
  "type": "webhook",
  "status": "active",
  "endpoint_url": "https://hooks.example.com/openengage",
  "event_types": ["journey.entered", "journey.completed", "message.delivered"],
  "concurrency_limit": 5,
  "timeout_ms": 5000,
  "max_attempts": 8,
  "signing_secret": "whsec_5b9e2f7a1c3d4e6f8091a2b3c4d5e6f7",
  "signing_secret_prefix": "whsec_5b9e",
  "signing_secret_rotated_at": null,
  "last_tested_at": null,
  "last_test_status": null,
  "created_at": "2026-12-28T12:30:00Z",
  "updated_at": "2026-12-28T12:30:00Z"
}
```

#### 10.1.2 `GET /v1/destinations`

| Property | Value |
|---|---|
| Purpose | List destinations |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `status` (`active` \| `disabled`, optional) |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [Destination…], "next_cursor": … }` (secret masked; `signing_secret_prefix` only).

```bash
curl -sS "http://localhost:8080/v1/destinations?limit=2" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
      "name": "Ops webhook",
      "type": "webhook",
      "status": "active",
      "endpoint_url": "https://hooks.example.com/openengage",
      "event_types": ["journey.entered", "journey.completed", "message.delivered"],
      "concurrency_limit": 5,
      "timeout_ms": 5000,
      "max_attempts": 8,
      "signing_secret_prefix": "whsec_5b9e",
      "signing_secret_rotated_at": null,
      "last_tested_at": null,
      "last_test_status": null,
      "created_at": "2026-12-28T12:30:00Z",
      "updated_at": "2026-12-28T12:30:00Z"
    }
  ],
  "next_cursor": null
}
```

#### 10.1.3 `GET /v1/destinations/{destination_id}`

| Property | Value |
|---|---|
| Purpose | Fetch one destination |
| Auth scope | `read` |
| Path params | `destination_id` |
| Rate limit | 600 requests/min |

**Responses:** `200` Destination (§3.9); `404 destination_not_found`.

```bash
curl -sS http://localhost:8080/v1/destinations/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "name": "Ops webhook",
  "type": "webhook",
  "status": "active",
  "endpoint_url": "https://hooks.example.com/openengage",
  "event_types": ["journey.entered", "journey.completed", "message.delivered"],
  "concurrency_limit": 5,
  "timeout_ms": 5000,
  "max_attempts": 8,
  "signing_secret_prefix": "whsec_5b9e",
  "signing_secret_rotated_at": null,
  "last_tested_at": null,
  "last_test_status": null,
  "created_at": "2026-12-28T12:30:00Z",
  "updated_at": "2026-12-28T12:30:00Z"
}
```

#### 10.1.4 `PATCH /v1/destinations/{destination_id}`

| Property | Value |
|---|---|
| Purpose | Update name/endpoint/event types/status/concurrency/timeout/attempts or rotate the signing secret |
| Auth scope | `admin` |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 60 requests/min |
| Side effects | Update `delivery.destinations`; audit `destination.updated` (and `destination.secret.rotated` when `signing_secret` is set) |

**Request body:** any subset of `name`, `endpoint_url`, `event_types`, `status` (`active` \| `disabled`), `concurrency_limit`, `timeout_ms`, `max_attempts`, `signing_secret` (32–128 visible ASCII chars). At least one field required.

**Responses:** `200` Destination with `signing_secret_prefix` updated; the full `signing_secret` is included **only** when it was rotated in this request. Errors: `404 destination_not_found`, `422 destination_url_blocked`, `422 invalid_payload`.

```bash
curl -sS -X PATCH http://localhost:8080/v1/destinations/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "event_types": ["journey.completed", "message.delivered"], "status": "active" }'
```

```json
{
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "name": "Ops webhook",
  "type": "webhook",
  "status": "active",
  "endpoint_url": "https://hooks.example.com/openengage",
  "event_types": ["journey.completed", "message.delivered"],
  "concurrency_limit": 5,
  "timeout_ms": 5000,
  "max_attempts": 8,
  "signing_secret_prefix": "whsec_5b9e",
  "signing_secret_rotated_at": null,
  "last_tested_at": null,
  "last_test_status": null,
  "created_at": "2026-12-28T12:30:00Z",
  "updated_at": "2026-12-28T12:35:00Z"
}
```

#### 10.1.5 `DELETE /v1/destinations/{destination_id}`

| Property | Value |
|---|---|
| Purpose | Delete a destination and cancel pending deliveries |
| Auth scope | `admin` |
| Rate limit | 60 requests/min |
| Side effects | Delete `delivery.destinations`; set pending `delivery.outbound_webhook_events` rows to `status = "cancelled"`; audit `destination.deleted` |

**Responses:** `204` no content; `404 destination_not_found`.

```bash
curl -sS -X DELETE http://localhost:8080/v1/destinations/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" -i
```

```
HTTP/1.1 204 No Content
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5
X-RateLimit-Limit: 600
X-RateLimit-Remaining: 599
X-RateLimit-Reset: 1798452060
```

#### 10.1.6 `POST /v1/destinations/{destination_id}/test`

| Property | Value |
|---|---|
| Purpose | Send one synthetic signed test event synchronously and report the HTTP result |
| Auth scope | `admin` |
| Idempotency | None (each call sends one request) |
| Rate limit | 20 requests/min |
| Side effects | One outbound HTTP request with the configured signing headers; audit `destination.tested`; updates `last_tested_at`/`last_test_status` |

The request envelope is:

```json
{
  "event_id": "evt_test_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "type": "destination.test",
  "occurred_at": "2026-12-28T10:00:00Z",
  "data": {
    "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
    "message": "This is a test event from Open-Engage."
  }
}
```

`destination.test` is a test-only type, not emitted by the platform and not one of the nine catalogue types.

**Responses:** `200` (the test result, even if the target returned an error):

```json
{
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "delivered": true,
  "http_status": 200,
  "latency_ms": 142,
  "response_body_preview": "ok",
  "error": null
}
```

`response_body_preview` is truncated to 1,024 bytes. If the URL is blocked by SSRF policy: `422 destination_url_blocked` with `errors[].code` set to the SSRF reason.

```bash
curl -sS -X POST http://localhost:8080/v1/destinations/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb/test \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" -d '{}'
```

#### 10.1.7 `GET /v1/destinations/{destination_id}/deliveries`

| Property | Value |
|---|---|
| Purpose | List outbound webhook deliveries (including DLQ/`dead`) |
| Auth scope | `read` |
| Path params | `destination_id` |
| Query params | `limit`, `cursor`, `status` (`pending` \| `delivering` \| `delivered` \| `failed` \| `dead` \| `cancelled`), `event_type` |
| Rate limit | 600 requests/min |

**Responses:** `200` → `{ "data": [OutboundDelivery…], "next_cursor": … }` (§3.15); `404 destination_not_found`.

```bash
curl -sS "http://localhost:8080/v1/destinations/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb/deliveries?status=dead&limit=10" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "webhook_event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cf",
      "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
      "event_type": "journey.completed",
      "subject_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "dedupe_key": "journey.completed:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
      "status": "dead",
      "attempts": 8,
      "due_at": null,
      "last_status_code": 500,
      "last_error": "http status 500",
      "delivered_at": null,
      "dead_lettered_at": "2026-12-29T10:00:00Z",
      "replay_of": null,
      "created_at": "2026-12-28T10:00:00Z",
      "updated_at": "2026-12-29T10:00:00Z",
      "payload": {
        "event_id": "evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
        "type": "journey.completed",
        "occurred_at": "2026-12-28T10:00:00Z",
        "data": {
          "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
          "version": 2,
          "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
          "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
          "outcome": "completed",
          "completed_at": "2026-12-28T10:00:00Z"
        }
      }
    }
  ],
  "next_cursor": null
}
```

#### 10.1.8 `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay`

| Property | Value |
|---|---|
| Purpose | Requeue a `failed`, `dead` or `cancelled` outbound webhook delivery as a new delivery row |
| Auth scope | `admin` |
| Path params | `destination_id`, `delivery_id` (the `delivery.outbound_webhook_events.webhook_event_id` to replay) |
| Idempotency | `Idempotency-Key` supported |
| Rate limit | 20 requests/min |
| Side effects | Insert a new `delivery.outbound_webhook_events` row with a new `webhook_event_id`, the same `payload`/`event_type`/`subject_id`, `dedupe_key = <original dedupe_key>:replay:<new_id>`, `replay_of = <original webhook_event_id>`, `status = "pending"`, `attempts = 0`, `due_at = now`; enqueue `delivery.webhook` job; audit `destination.delivery.replayed` |

**Responses:** `202` the new OutboundDelivery with `status: "pending"`:

```json
{
  "webhook_event_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d6",
  "destination_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb",
  "event_type": "journey.completed",
  "subject_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "dedupe_key": "journey.completed:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9:replay:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d6",
  "status": "pending",
  "attempts": 0,
  "due_at": "2026-12-29T11:00:00Z",
  "last_status_code": null,
  "last_error": null,
  "delivered_at": null,
  "dead_lettered_at": null,
  "replay_of": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cf",
  "created_at": "2026-12-29T11:00:00Z",
  "updated_at": "2026-12-29T11:00:00Z",
  "payload": {
    "event_id": "evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
    "type": "journey.completed",
    "occurred_at": "2026-12-28T10:00:00Z",
    "data": {
      "journey_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8",
      "version": 2,
      "run_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "outcome": "completed",
      "completed_at": "2026-12-28T10:00:00Z"
    }
  }
}
```

**Errors:** `404 destination_not_found`; `404 delivery_not_found` (actually `webhook_event_id`); `409 delivery_not_replayable` (original status is `pending`, `delivering` or `delivered`).

```bash
curl -sS -X POST http://localhost:8080/v1/destinations/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cb/deliveries/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cf/replay \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" -d '{}'
```

### 10.2 Outbound event envelope and catalogue

A journey webhook node produces a directed `journey.webhook` event for its configured active destination. This type is separate from the nine subscribable types below. It bypasses subscription matching and still goes through the delivery queue, activation policy, signing and retry handling. The node accepts an object payload up to 32,768 bytes and renders string values against the run context. The rendered payload must fit the same limit.

**Envelope (exact 4 top-level fields; field name `event_id` matches `04-security-and-reliability.md` §7.5):**

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | Logical event id: `evt_` + 32 lowercase hex (UUID v7 hex). Same value as `X-OpenEngage-Event-Id` |
| `type` | string | One of the nine catalogue types below |
| `occurred_at` | string | RFC 3339 UTC |
| `data` | object | Type-specific object below |

**Event type catalogue** (from `00-SPEC-INDEX.md` §5; column `delivery.destinations.event_types`):

| Event type | `data` fields |
|---|---|
| `journey.entered` | `journey_id`, `version`, `run_id`, `user_id`, `trigger_type`, `entry_epoch`, `entered_at` |
| `journey.completed` | `journey_id`, `version`, `run_id`, `user_id`, `outcome` (`"completed"`), `completed_at` |
| `journey.exited` | `journey_id`, `version`, `run_id`, `user_id`, `reason` (e.g. `"exit_condition"`, `"unsubscribed"`, `"suppressed"`), `exited_at` |
| `message.sent` | `message_id`, `user_id`, `journey_id`, `run_id`, `node_id`, `channel`, `provider`, `provider_message_id`, `sent_at` |
| `message.delivered` | `message_id`, `user_id`, `channel`, `provider`, `provider_message_id`, `delivered_at` |
| `message.bounced` | `message_id`, `user_id`, `channel`, `provider`, `bounce_type`, `bounce_subtype`, `status_reason`, `bounced_at` |
| `message.failed` | `message_id`, `user_id`, `channel`, `provider`, `status_reason`, `failed_at` |
| `segment.membership.changed` | `segment_id`, `user_id`, `action` (`"entered"` \| `"exited"`), `rule_version`, `changed_at` |
| `profile.deleted` | `user_id`, `request_id`, `deleted_at` |

Each event is fanned out to every active destination whose `event_types` array contains the type (empty array in the table means all nine). Delivery rows are unique on `(destination_id, dedupe_key)`.

### 10.3 HMAC signature

Outbound HTTP request headers:

| Header | Value |
|---|---|
| `Content-Type` | `application/json` |
| `User-Agent` | `OpenEngage-Webhook/0.1` |
| `X-OpenEngage-Event-Id` | `event_id` (e.g. `evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5`) |
| `X-OpenEngage-Event-Type` | e.g. `journey.completed` |
| `X-OpenEngage-Delivery-Id` | `webhook_event_id` (delivery row UUID v7) |
| `X-OpenEngage-Attempt` | 1-based attempt number |
| `X-OpenEngage-Timestamp` | Unix seconds UTC, decimal, e.g. `1798452000` |
| `X-OpenEngage-Signature` | `v1=<lowercase hex HMAC-SHA256>` |

**Exact string to sign:**

```
signed_payload = X-OpenEngage-Timestamp + "." + raw_request_body
```

- `X-OpenEngage-Timestamp` is the exact ASCII decimal string of the header value.
- `raw_request_body` is the exact UTF-8 bytes sent over the wire, with no re-serialization or whitespace changes.
- `X-OpenEngage-Signature = "v1=" + lowercase_hex(HMAC_SHA256(key = UTF8(signing_secret), msg = UTF8(signed_payload)))`.
- HMAC-SHA256 per RFC 2104 (Context7 `/websites/rfc-editor_rfc`, https://www.rfc-editor.org/rfc/rfc2104.html). Receivers should reject messages whose timestamp is more than 300 seconds from their clock and deduplicate on `X-OpenEngage-Delivery-Id`.

**Worked example** (body length 345 bytes, timestamp `1798452000` = `2026-12-28T10:00:00Z`, secret `whsec_5b9e2f7a1c3d4e6f8091a2b3c4d5e6f7`):

```
body = {"event_id":"evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5","type":"journey.completed","occurred_at":"2026-12-28T10:00:00Z","data":{"journey_id":"0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8","version":2,"run_id":"0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9","user_id":"usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5","outcome":"completed","completed_at":"2026-12-28T10:00:00Z"}}
signed_payload = 1798452000.{"event_id":"evt_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5","type":"journey.completed","occurred_at":"2026-12-28T10:00:00Z","data":{"journey_id":"0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c8","version":2,"run_id":"0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c9","user_id":"usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5","outcome":"completed","completed_at":"2026-12-28T10:00:00Z"}}
X-OpenEngage-Signature: v1=3d6980621bc0b0f594c9ee86b11e8acca132802dd3953961db34bef7f5d9f7f1
```

**Verification:** recompute `HMAC-SHA256(signing_secret, timestamp + "." + raw_body)`, hex-encode, prefix `v1=`, and compare in constant time against `X-OpenEngage-Signature`; reject timestamps more than 300 seconds from the receiver clock and deduplicate on `X-OpenEngage-Delivery-Id`. (Language-specific snippets are illustrative only and not part of the wire contract.)

### 10.4 Retry schedule, DLQ and policy gate

| Item | Contract |
|---|---|
| Success | Any `2xx` HTTP response |
| Retryable failure | Network error, timeout (`timeout_ms`), `408`, `425`, `429`, `5xx` |
| Permanent failure | Any other `4xx` (e.g. `400`, `401`, `403`, `404`, `410`, `422`) → `status = "dead"` immediately |
| Attempts | `delivery.destinations.max_attempts` (default `8`; initial + 7 retries) |
| Backoff after attempt n | `[5, 30, 120, 600, 3600, 21600, 86400]` seconds for n = 1..7, with ±20% jitter; `Retry-After` on `429`/`503` overrides when larger, capped at 86,400 s |
| After the last attempt | `status = "dead"` (DLQ), `dead_lettered_at` set; retained 14 days (`retention.jobs_dead_days`) |
| Replay | `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` inserts a new row with `replay_of` and the full 5-field envelope re-sent with the same `event_id` |
| Concurrency | Per destination, at most `concurrency_limit` (default 5, max 100) in-flight deliveries; a slow destination cannot block other destinations |
| Redirects | Follow up to 3 redirects; **every hop is re-validated** with the full SSRF rules of `04` §7 (HTTPS only unless dev-loopback, deny ranges, DNS pinning). Missing `Location`, >3 hops, or any hop failing validation = permanent failure (`dead`) |
| Delivery statuses | `pending` \| `delivering` \| `delivered` \| `failed` \| `dead` \| `cancelled` |
| Policy gate (`ActivationPolicyGate`) | (1) erased user → delivery `cancelled`, `last_error = "user_erased"`; (2) latest consent `(channel="webhook", purpose="analytics")` is `denied` or `revoked` → `cancelled`, `last_error = "consent_required"`; (3) active suppression on channel `webhook` with reason `erasure` (or any suppression with `expires_at IS NULL`) → `cancelled`, `last_error = "suppressed"`. **Frequency caps and quiet hours never apply.** |

---


## 11. Privacy: erasure, retention and key destruction

Erasure objects are `identity.deletion_requests` rows plus `identity.deletion_request_steps` rows. A tombstone (`deletion_requests` row) is retained for 365 days: `GET /v1/profiles/{user_id}` returns `410 user_erased` when no profile exists but a tombstone does; unknown or foreign ids return `404 profile_not_found`. Re-ingesting an identifier of an erased profile creates a new profile and new DEK, while the retained `reason = 'erasure'` suppression blocks sends (`04-security-and-reliability.md` §5.3).

### 11.1 `POST /v1/privacy/erasure`

| Property | Value |
|---|---|
| Purpose | Create an erasure request and run the deletion saga (block sends, destroy DEK, row deletion, destination delete, canary reads, audit bundle) |
| Auth scope | `privacy:erase` |
| Idempotency | `Idempotency-Key` supported. An open (pending/in_progress) request for the same user → `409 erasure_in_progress`; an already erased user → `410 user_erased` |
| Rate limit | 60 requests/min |
| Side effects | Insert `identity.deletion_requests` + 9 `identity.deletion_request_steps` rows, enqueue `erasure.step` jobs, audit `erasure.requested` |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `user_id` | string | **Yes** | — | Must exist as a profile |
| `reason` | string | No | `user_request` | `user_request` \| `legal` \| `admin` |
| `metadata` | object | No | `{}` | Stored in audit payload; never contains PII |

**Responses:** `202` ErasureRequest (§3.10) with `status: "pending"`.

**Errors:** `404 profile_not_found`; `409 erasure_in_progress`; `410 user_erased`; `422 invalid_payload`.

```bash
curl -sS -X POST http://localhost:8080/v1/privacy/erasure \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5", "reason": "user_request", "metadata": { "ticket": "1234" } }'
```

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "related_user_ids": [],
  "status": "pending",
  "reason": "user_request",
  "requested_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "requested_at": "2026-12-28T10:00:00Z",
  "started_at": null,
  "key_destroyed_at": null,
  "completed_at": null,
  "canary_result": {},
  "audit_bundle": null,
  "error": null,
  "updated_at": "2026-12-28T10:00:00Z",
  "steps": [
    { "step_name": "block_sends", "step_order": 1, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "destroy_dek", "step_order": 2, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_identity_rows", "step_order": 3, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_events", "step_order": 4, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_delivery_rows", "step_order": 5, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "delete_analytics_rows", "step_order": 6, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "destination_delete", "step_order": 7, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "canary_reads", "step_order": 8, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" },
    { "step_name": "audit_bundle", "step_order": 9, "status": "pending", "attempts": 0, "result": {}, "error": null, "started_at": null, "completed_at": null, "updated_at": "2026-12-28T10:00:00Z" }
  ]
}
```

### 11.2 `GET /v1/privacy/erasure`

| Property | Value |
|---|---|
| Purpose | List erasure requests |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `status` (`pending` \| `in_progress` \| `completed` \| `failed` \| `cancelled`), `user_id` |
| Rate limit | 60 requests/min |

**Responses:** `200` → `{ "data": [ErasureRequest…], "next_cursor": … }`.

```bash
curl -sS "http://localhost:8080/v1/privacy/erasure?status=completed&limit=2" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
      "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
      "related_user_ids": [],
      "status": "completed",
      "reason": "user_request",
      "requested_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
      "requested_at": "2026-12-28T10:00:00Z",
      "started_at": "2026-12-28T10:00:01Z",
      "key_destroyed_at": "2026-12-28T10:00:02Z",
      "completed_at": "2026-12-28T10:00:09Z",
      "canary_result": { "profile_absent": true, "events_count": 0, "pii_unreadable": true, "sends_blocked": true },
      "audit_bundle": null,
      "error": null,
      "updated_at": "2026-12-28T10:00:09Z",
      "steps": []
    }
  ],
  "next_cursor": null
}
```

### 11.3 `GET /v1/privacy/erasure/{request_id}`

| Property | Value |
|---|---|
| Purpose | Poll one erasure request |
| Auth scope | `read` |
| Path params | `request_id` |
| Rate limit | 60 requests/min |

**Responses:** `200` ErasureRequest (§3.10); `404 erasure_request_not_found`.

```bash
curl -sS http://localhost:8080/v1/privacy/erasure/0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4cc",
  "user_id": "usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
  "related_user_ids": [],
  "status": "completed",
  "reason": "user_request",
  "requested_by": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
  "requested_at": "2026-12-28T10:00:00Z",
  "started_at": "2026-12-28T10:00:01Z",
  "key_destroyed_at": "2026-12-28T10:00:02Z",
  "completed_at": "2026-12-28T10:00:09Z",
  "canary_result": { "profile_absent": true, "events_count": 0, "pii_unreadable": true, "sends_blocked": true },
  "audit_bundle": null,
  "error": null,
  "updated_at": "2026-12-28T10:00:09Z",
  "steps": [
    { "step_name": "block_sends", "step_order": 1, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:01Z", "completed_at": "2026-12-28T10:00:01Z", "updated_at": "2026-12-28T10:00:01Z" },
    { "step_name": "destroy_dek", "step_order": 2, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:01Z", "completed_at": "2026-12-28T10:00:02Z", "updated_at": "2026-12-28T10:00:02Z" },
    { "step_name": "delete_identity_rows", "step_order": 3, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:02Z", "completed_at": "2026-12-28T10:00:03Z", "updated_at": "2026-12-28T10:00:03Z" },
    { "step_name": "delete_events", "step_order": 4, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:03Z", "completed_at": "2026-12-28T10:00:04Z", "updated_at": "2026-12-28T10:00:04Z" },
    { "step_name": "delete_delivery_rows", "step_order": 5, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:04Z", "completed_at": "2026-12-28T10:00:05Z", "updated_at": "2026-12-28T10:00:05Z" },
    { "step_name": "delete_analytics_rows", "step_order": 6, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:05Z", "completed_at": "2026-12-28T10:00:06Z", "updated_at": "2026-12-28T10:00:06Z" },
    { "step_name": "destination_delete", "step_order": 7, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:06Z", "completed_at": "2026-12-28T10:00:07Z", "updated_at": "2026-12-28T10:00:07Z" },
    { "step_name": "canary_reads", "step_order": 8, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:07Z", "completed_at": "2026-12-28T10:00:08Z", "updated_at": "2026-12-28T10:00:08Z" },
    { "step_name": "audit_bundle", "step_order": 9, "status": "completed", "attempts": 1, "result": {}, "error": null, "started_at": "2026-12-28T10:00:08Z", "completed_at": "2026-12-28T10:00:09Z", "updated_at": "2026-12-28T10:00:09Z" }
  ]
}
```

### 11.4 `POST /v1/privacy/retention/purge`

| Property | Value |
|---|---|
| Purpose | Report and optionally execute retention purge; `dry_run` defaults to `true` |
| Auth scope | `privacy:erase` (both dry-run report and execution; Revision 3 — no separate role requirement) |
| Idempotency | `Idempotency-Key` supported; serialized by the `retention.purge` job dedupe key per data class per day |
| Rate limit | 6 requests/min |
| Side effects | When `dry_run: false`: drops events partitions older than the cutoff and deletes other classes; audit `privacy.retention.purge.executed` (dry-run audits `privacy.retention.purge.dry_run`) |

**Request body**

| Field | Type | Required | Default | Constraints |
|---|---|---|---|---|
| `dry_run` | boolean | No | `true` | `true` reports counts only; `false` executes |

**Responses:** `200` RetentionPurgeResult (§3.15):

```json
{
  "dry_run": true,
  "at": "2026-12-28T03:15:00Z",
  "retention_days": {
    "events": 30,
    "ingest_dedupe": 1,
    "provider_events": 30,
    "journey_closed_runs": 90,
    "jobs_done": 7,
    "jobs_dead": 14,
    "send_ledger": 365,
    "audit_log": 365,
    "analytics_rollups": 180,
    "export_files": 7,
    "deletion_requests": 365
  },
  "candidates": {
    "events_partitions": ["events_p20261101"],
    "events_rows": 86400000,
    "ingest_dedupe_rows": 123456,
    "provider_events_rows": 4567,
    "journey_runs_rows": 8910,
    "jobs_done_rows": 1200,
    "jobs_dead_rows": 12,
    "analytics_rollups_rows": 34567,
    "export_files": 3
  },
  "executed": false
}
```

**Errors:** `403 insufficient_scope` (missing `privacy:erase`); `422 invalid_payload`; `401/429/5xx` per §2.3.

```bash
curl -sS -X POST http://localhost:8080/v1/privacy/retention/purge \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "dry_run": true }'
```

**Automatic retention:** the worker's `retention.purge` job runs daily at `03:15 UTC`, ensuring future daily partitions and dropping partitions entirely older than `OPENENGAGE_RAW_RETENTION_DAYS` (default **30**, allowed **7–90**; env or `app.limits` key `retention.events_days`). One partition per transaction, metadata-only `DROP TABLE events.events_pYYYY_MM_DD` (never `DELETE` from the partition parent).

**Key destruction (outside the backup set):** the `destroy_dek` step (a) deletes the wrapped DEK and ciphertext in `identity.pii_vault` (`wrapped_dek = NULL`, `ciphertext = NULL`, `nonce = NULL`, `auth_tag = NULL`, `destroyed_at`, `destroyed_by_request_id`) and (b) inserts a row into `identity.key_destruction_ledger` (`destruction_id`, `user_id`, `key_id`, `request_id`, `destroyed_at`, `master_key_ref`, `reason`, `applied_at`, `recorded_at`). In production this ledger must live **outside** the backup set: `OPENENGAGE_KDL_DSN` is the only supported variable and points at a separate PostgreSQL database/instance (there is no file-path ledger variant; a local SQLite/PostgreSQL file ledger is NOT supported). The backup/restore recipe excludes it and replays it into the restored database before serving traffic. On startup and on every decrypt the app refuses to decrypt any `key_id` present in the ledger. This makes a restored backup still unable to read an erased user's PII (CI test: restore backup → canary reads empty).

---


## 12. Admin and operational endpoints

### 12.1 `GET /healthz`

| Property | Value |
|---|---|
| Purpose | Liveness probe |
| Auth | None |
| Rate limit | 6,000 requests/min |
| Responses | `200` `{"status":"ok"}` (`Content-Type: application/json`, `Cache-Control: no-store`) |

```bash
curl -sS http://localhost:8080/healthz
```

```json
{ "status": "ok" }
```

`/healthz` never touches the database; it returns `200` while the process is alive.

### 12.2 `GET /readyz`

The database probe has a two-second deadline and checks for the API key table, the segment sweep cursor and the outbound event constraint supporting `journey.webhook`. This is a schema compatibility check. Each of the segment, journey, delivery, privacy and import workers must have completed a successful pass within 60 seconds, including after startup. The dashboard uses the same checks.

| Property | Value |
|---|---|
| Purpose | Readiness probe: Postgres reachable, migrations applied, worker heartbeat fresh |
| Auth | None |
| Rate limit | 6,000 requests/min |
| Responses | `200` `{"status":"ready","checks":{"postgres":"ok","migrations":"ok","worker":"ok"}}`; `503` Problem Details `code: "service_unavailable"` with one `errors[]` entry per failed check (e.g. `field: "migrations"`) |

```bash
curl -sS http://localhost:8080/readyz
```

```json
{
  "status": "ready",
  "checks": { "postgres": "ok", "migrations": "ok", "worker": "ok" }
}
```

503 example:

```json
{
  "type": "https://docs.openengage.dev/problems/service_unavailable",
  "title": "Service unavailable",
  "status": 503,
  "detail": "Readiness check failed: database migrations are pending.",
  "instance": "urn:openengage:request:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "code": "service_unavailable",
  "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5",
  "errors": [
    { "field": "migrations", "code": "service_unavailable", "message": "schema version 2026122800 is not applied" }
  ]
}
```

### 12.3 `GET /metrics`

| Property | Value |
|---|---|
| Purpose | Prometheus text-format metrics for every exit-ramp trigger and SLO |
| Auth | `read` scope, unless `OPENENGAGE_METRICS_PUBLIC=true` (then none) |
| Rate limit | 600 requests/min |
| Responses | `200` with `Content-Type: text/plain; version=0.0.4; charset=utf-8` |

Metric families that must be present (labels in braces):

| Metric | Type | Purpose / trigger |
|---|---|---|
| `openengage_build_info{version}` | gauge | Build version |
| `openengage_ingest_requests_total{endpoint,status}` | counter | Ingest volume and error mix |
| `openengage_ingest_events_total{endpoint,result}` | counter | `result` = `accepted` \| `duplicate` \| `rejected` \| `quarantined` |
| `openengage_ingest_ack_duration_seconds` | histogram | Ingest ack p95 ≤ 150 ms, p99 ≤ 300 ms |
| `openengage_profile_read_duration_seconds` | histogram | Profile read p95 ≤ 50 ms |
| `openengage_segment_membership_delay_seconds` | histogram | Event → membership p95 ≤ 5 s |
| `openengage_segment_dirty_backlog_age_seconds` | gauge | Dirty backlog < 60 s |
| `openengage_segment_dirty_users_pending` | gauge | Pending dirty users |
| `openengage_segment_rule_eval_duration_seconds` | histogram | Single-pass per-user evaluation |
| `openengage_segment_sweep_duration_seconds` | histogram | Absence/window sweep ≤ 60 s worst case |
| `openengage_journey_timer_delay_seconds` | histogram | Timer wake p95 ≤ 30 s |
| `openengage_journey_event_wait_delay_seconds` | histogram | Event wait / exit-while-waiting p95 ≤ 5 s |
| `openengage_delivery_handoff_duration_seconds` | histogram | Decision → provider attempt p95 ≤ 30 s |
| `openengage_policy_gate_duration_seconds` | histogram | SendPolicyGate p95 ≤ 100 ms |
| `openengage_counter_lock_wait_seconds` | histogram | Trigger to Valkey if p99 > 50 ms |
| `openengage_provider_webhook_to_state_seconds` | histogram | Provider webhook → caps/profile p95 ≤ 60 s |
| `openengage_outbox_lag_seconds` | gauge | Outbox/delivery backlog |
| `openengage_jobs_pending{kind}` | gauge | Pending `delivery.jobs` rows per kind |
| `openengage_jobs_dead{kind}` | gauge | DLQ rows per kind |
| `openengage_events_partition_bytes{partition}` | gauge | Event storage growth |
| `openengage_disk_growth_bytes_per_day` | gauge | Disk growth/day trigger |
| `openengage_restore_drill_duration_seconds` | gauge | Last restore drill duration |
| `openengage_postgres_dead_tuples{table}` | gauge | Vacuum/dead-tuple SLO |
| `openengage_provider_errors_total{provider,class}` | counter | Provider error mix |
| `openengage_webhook_deliveries_total{destination_id,status}` | counter | Outbound delivery outcomes |
| `openengage_send_ledger_total{channel,status,status_reason}` | counter | Send outcomes/blocks |
| `openengage_erasure_duration_seconds{phase}` | histogram | `phase` = `key_destroyed` \| `hot_tables` \| `full_saga` |

Example response (abridged):

```bash
curl -sS http://localhost:8080/metrics -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```
# HELP openengage_ingest_ack_duration_seconds Ingest ack latency
# TYPE openengage_ingest_ack_duration_seconds histogram
openengage_ingest_ack_duration_seconds_bucket{le="0.15"} 9920
openengage_ingest_ack_duration_seconds_bucket{le="0.3"} 9990
openengage_ingest_ack_duration_seconds_bucket{le="+Inf"} 10000
openengage_ingest_ack_duration_seconds_sum 812.4
openengage_ingest_ack_duration_seconds_count 10000
# HELP openengage_segment_dirty_backlog_age_seconds Oldest dirty user age
# TYPE openengage_segment_dirty_backlog_age_seconds gauge
openengage_segment_dirty_backlog_age_seconds 1.8
# HELP openengage_jobs_dead Jobs in DLQ
# TYPE openengage_jobs_dead gauge
openengage_jobs_dead{kind="outbound_webhook"} 0
```

### 12.4 `GET /openapi.json`

| Property | Value |
|---|---|
| Purpose | The OpenAPI 3.1 artifact for this API |
| Auth | None |
| Rate limit | 600 requests/min |
| Responses | `200` `Content-Type: application/json`; body is an OpenAPI 3.1.0 document (`"openapi": "3.1.0"`, `"info": {"title": "Open-Engage API", "version": "0.1.0"}`, `"servers": [{"url": "/"}]`) describing every path in `00-SPEC-INDEX.md` §5 plus the endpoints in §17; `ETag` = SHA-256 of the served bytes |

```bash
curl -sS http://localhost:8080/openapi.json | head -c 200
```

```json
{"openapi":"3.1.0","info":{"title":"Open-Engage API","version":"0.1.0"},"servers":[{"url":"/"}],"paths":{"/v1/track":{"post":{"summary":"Track an event"}}}}
```

### 12.5 `GET /v1/limits`

| Property | Value |
|---|---|
| Purpose | Return the live limits registry so clients can discover limits without reading docs |
| Auth scope | `read` |
| Rate limit | 600 requests/min |
| Responses | `200` LimitsResponse (§3.12) |

The response mirrors the runtime constants in §14 (and the env vars listed there).
Example (abridged):
```bash
curl -sS http://localhost:8080/v1/limits -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```
```json
{
  "registry_version": "2026-12-28",
  "ingest": {
    "max_request_bytes": 32768,
    "max_batch_request_bytes": 512000,
    "max_event_bytes": 32768,
    "max_batch_events": 2500,
    "max_message_id_length": 100,
    "max_identity_length": 256,
    "max_event_type_length": 100,
    "dedupe_window_seconds": 86400,
    "events_per_second": 5000,
    "events_per_minute": 300000,
    "events_per_hour": 3600000,
    "single_requests_per_minute": 1200,
    "batch_requests_per_minute": 120
  },
  "api": { "requests_per_minute": 600 },
  "admin": {
    "max_json_body_bytes": 1048576,
    "max_journey_body_bytes": 262144,
    "static_members_csv_bytes": 5242880,
    "static_members_max_rows": 100000,
    "page_default": 50,
    "page_max": 200
  },
  "retention": { "raw_events_days": 30, "raw_events_min_days": 7, "raw_events_max_days": 90, "provider_events_days": 30, "closed_runs_days": 90, "dlq_days": 14, "export_files_days": 7 },
  "webhooks": { "max_destinations": 50, "timeout_ms": 5000, "timeout_max_ms": 30000, "max_attempts": 8, "default_max_concurrency": 5, "retry_backoff_seconds": [5, 30, 120, 600, 3600, 21600, 86400] },
  "rules": { "max_depth": 8, "max_nodes": 100, "max_children_per_group": 20, "max_event_predicates": 20, "max_attribute_predicates": 50, "max_in_values": 100, "max_window_days": 90 },
  "journeys": { "min_ab_variants": 2, "max_ab_variants": 4, "max_nodes": 50, "max_edges": 100 },
  "entities": { "max_segments": 1000, "max_journeys": 500, "max_templates": 1000, "max_destinations": 50 },
  "quotas": { "monthly_events": 3000000000 }
}
```

### 12.6 `GET /v1/usage`

| Property | Value |
|---|---|
| Purpose | Current UTC calendar-month usage and quota remaining |
| Auth scope | `read` |
| Rate limit | 600 requests/min |
| Responses | `200` UsageResponse (§3.13) |

```bash
curl -sS http://localhost:8080/v1/usage -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "period_start": "2026-12-01T00:00:00Z",
  "period_end": "2027-01-01T00:00:00Z",
  "as_of": "2026-12-28T10:00:00Z",
  "events_ingested": 1180000,
  "events_duplicate": 20000,
  "events_rejected": 3456,
  "events_quarantined": 12,
  "api_requests": 45210,
  "messages_queued": { "email": 12000, "sms": 3400 },
  "messages_sent": { "email": 11800, "sms": 3350 },
  "messages_delivered": { "email": 11500, "sms": 3200 },
  "messages_suppressed": { "email": 210, "sms": 15 },
  "messages_failed": { "email": 30, "sms": 35 },
  "segments": { "count": 42, "memberships": 984321 },
  "journeys": { "count": 8, "active_runs": 1200 },
  "profiles": { "count": 250000 },
  "monthly_event_quota": 3000000000,
  "monthly_event_quota_remaining": 2998820000,
  "storage": { "events_bytes": 1234567890, "exports_bytes": 123456 },
  "api_keys_expiring_soon": []
}
```

### 12.7 ~~`GET /v1/workspaces`~~ (removed)

Removed in the single-tenant v0.1 reset (`MULTI_TENANCY = OUT_OF_SCOPE_V1`). The route does not exist and returns `404 not_found` with the standard Problem Details body. There is no workspace list, switcher, or per-workspace quota; limits/usage are instance-wide (§12.5, §12.6, §14.4).

### 12.8 `GET /v1/audit-log`

| Property | Value |
|---|---|
| Purpose | List audit log entries (default newest first) |
| Auth scope | `read` |
| Query params | `limit`, `cursor`, `event_type`, `actor_type`, `subject_type`, `subject_id`, `from` (RFC 3339 inclusive), `to` (RFC 3339 exclusive) |
| Rate limit | 600 requests/min |
| Responses | `200` → `{ "data": [AuditLogEntry…], "next_cursor": … }`; `422 invalid_payload` (bad filter) |

Audit `event_type` values written by this API (minimum set): `profile.merged`, `profile.unmerged`, `profile.suppressed`, `profile.exported`, `consent.recorded`, `segment.created`, `segment.updated`, `segment.deleted`, `segment.reconciled`, `segment.members.uploaded`, `segment.snapshot.created`, `segment.export.created`, `journey.created`, `journey.updated`, `journey.activated`, `journey.paused`, `journey.triggered`, `journey_run.cancelled`, `template.created`, `destination.created`, `destination.updated`, `destination.deleted`, `destination.tested`, `destination.secret.rotated`, `destination.delivery.replayed`, `erasure.requested`, `erasure.completed`, `privacy.retention.purge.executed`, `privacy.dsar.exported`, `privacy.retention.purge.dry_run`.

```bash
curl -sS "http://localhost:8080/v1/audit-log?event_type=segment.updated&limit=1" \
  -H "Authorization: Bearer $OPENENGAGE_API_KEY"
```

```json
{
  "data": [
    {
      "entry_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d0",
      "seq": 1024,
      "event_type": "segment.updated",
      "actor_type": "api_key",
      "actor_id": "api_key:0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4d2",
      "subject_type": "segment",
      "subject_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c7",
      "payload": { "rule_version": 3, "request_id": "0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5" },
      "prev_hash": "b3b9c4f0e1a2d3c4b5a69788796a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d0e9f8a",
      "entry_hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      "created_at": "2026-12-28T09:00:00Z"
    }
  ],
  "next_cursor": null
}
```

---

## 13. Provider webhooks and unsubscribe

Provider webhooks are unauthenticated by API key and **signature-verified**. Contract: **always return 2xx after durable persist**; never swallow verification failures; a persist failure returns 503 so the provider retries.

Common properties for both:

| Property | Value |
|---|---|
| Auth | Provider signature only (SES/SNS signature or Twilio `X-Twilio-Signature`) |
| API key scope | None (`Authorization`/`X-Write-Key` ignored) |
| Idempotency | `delivery.provider_events` unique on `(provider, provider_event_id)` — replayed callbacks are recorded once and still return 200 |
| Rate limit | Valid signed requests are not instance-rate-limited; invalid-signature requests are throttled at 100 requests/min per client IP |
| Request size | ≤ 1,048,576 bytes (1 MiB) |
| Latency target | provider webhook → caps/profile updated p95 ≤ 60 s |
| Response on success | `200 OK` with an empty body, after the transaction commits (duplicates also return 200) |
| Verification failure | `401 invalid_signature`, nothing persisted |
| Verification cannot run (cert fetch timeout, missing secret) | `503 service_unavailable` (provider retries) |
| Unparseable body after valid signature | `400 invalid_provider_payload` |
| Persist failure | `503 service_unavailable` (provider retries) |

### 13.1 `POST /webhooks/providers/ses`

**Accepted Content-Type:** `text/plain` (SNS default) or `application/json`.

**Body: Amazon SNS HTTP notification envelope.** Fields (Context7 `/websites/aws_amazon_sns`, https://docs.aws.amazon.com/sns/latest/dg/http-notification-json.html and https://docs.aws.amazon.com/pdfs/sns/latest/dg/sns-dg.pdf): `Type` (`Notification` \| `SubscriptionConfirmation` \| `UnsubscribeConfirmation`), `MessageId`, `TopicArn`, `Subject` (optional), `Message` (JSON string), `Timestamp`, `SignatureVersion` (`"1"` = SHA1withRSA, `"2"` = SHA256withRSA), `Signature` (base64), `SigningCertURL`, `UnsubscribeURL`.

**Exact verification algorithm:**

1. Reject bodies larger than 1,048,576 bytes with `413 payload_too_large` before parsing.
2. Parse the JSON body. If `Type == "SubscriptionConfirmation"` or `"UnsubscribeConfirmation"`: verify the signature (steps 3–6), then log and return `200` (empty body). Open-Engage does **not** auto-confirm subscriptions; the operator confirms the SNS subscription in the AWS console.
3. Validate `SigningCertURL`: scheme must be `https`, host must match `^sns\.[a-z0-9-]+\.amazonaws\.com$`, path must end in `.pem`. Fetch the certificate with a 5 s timeout and a 64 KiB cap; cache it for 24 h. Any other URL → `401 invalid_signature`.
4. Build the string to sign from the fields in this exact order, skipping `Subject` if absent: `Message`, `MessageId`, `Subject`, `Timestamp`, `TopicArn`, `Type`. Concatenate `FIELD + "\n" + VALUE + "\n"` for every field **except** the last (`Type`), which has no trailing newline. (Matches AWS's reference loop: append `"$FIELD\n$VALUE"`, then append `"\n"` if `FIELD != "Type"` — https://docs.aws.amazon.com/sns/latest/dg/sns-verify-signature-of-message-verify-message-signature.html.)
5. Base64-decode `Signature`. Verify with the certificate's public key: `SignatureVersion` `"1"` → SHA1withRSA; `"2"` → SHA256withRSA.
6. `TopicArn` must equal `OPENENGAGE_SES_SNS_TOPIC_ARN`. If the env var is not configured, return `503 service_unavailable` (SES webhook not configured). A mismatched `TopicArn` → `401 invalid_signature`.
7. Parse `Message` as JSON (the SES notification). Support both top-level `notificationType` (SES notifications) and `eventType` (SES event publishing) — Context7 `/websites/aws_amazon_ses_dg`, https://docs.aws.amazon.com/ses/latest/dg/notification-contents.html and https://docs.aws.amazon.com/ses/latest/dg/event-publishing-retrieving-sns-contents.html. **EventBridge envelope:** if the JSON body has `source == "aws.ses"` and a `detail` object instead of `Message`, the SES notification is `detail` (it carries `eventType`, `mail`, `bounce`/`complaint`/`delivery`), and `provider_event_id` is the EventBridge `id` (Context7 `/websites/aws_amazon_ses_dg`, https://docs.aws.amazon.com/ses/latest/dg/monitoring-eventbridge.html). SNS (`Message`) is the default delivery path; SNS signature verification still applies to SNS bodies.
8. In one transaction: `INSERT INTO delivery.provider_events … ON CONFLICT DO NOTHING`; if inserted, apply the ledger/suppression/profile/journey updates below. The response is written only after the commit.

**Example request body:**

```json
{
  "Type": "Notification",
  "MessageId": "22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324",
  "TopicArn": "arn:aws:sns:us-east-1:123456789012:openengage-ses-events",
  "Subject": "Amazon SES Email Event Notification",
  "Message": "{\"eventType\":\"Bounce\",\"bounce\":{\"bounceType\":\"Permanent\",\"bounceSubType\":\"General\",\"bouncedRecipients\":[{\"emailAddress\":\"jane@example.com\",\"action\":\"failed\",\"status\":\"5.1.1\",\"diagnosticCode\":\"smtp; 550 5.1.1 user unknown\"}],\"timestamp\":\"2026-12-28T10:00:02.000Z\",\"feedbackId\":\"01000157c44f053b-61b59c11-9236-11e6-8f96-7be8aexample-000000\"},\"mail\":{\"timestamp\":\"2026-12-28T10:00:01.000Z\",\"messageId\":\"0100018b-8f2c-4f1e-9c0a-EXAMPLE000001-000000\",\"source\":\"noreply@example.com\",\"destination\":[\"jane@example.com\"]}}",
  "Timestamp": "2026-12-28T10:00:02.000Z",
  "SignatureVersion": "1",
  "Signature": "EXAMPLEw6JRN...",
  "SigningCertURL": "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-f3ecfb7224c7233fe7bb5f59f96de52f.pem",
  "UnsubscribeURL": "https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=arn:aws:sns:us-east-1:123456789012:openengage-ses-events:c9135db0-26c4-47ec-8998-413945fb5a96"
}
```

Decoded `Message` (SES notification):

```json
{
  "eventType": "Bounce",
  "bounce": {
    "bounceType": "Permanent",
    "bounceSubType": "General",
    "bouncedRecipients": [
      {
        "emailAddress": "jane@example.com",
        "action": "failed",
        "status": "5.1.1",
        "diagnosticCode": "smtp; 550 5.1.1 user unknown"
      }
    ],
    "timestamp": "2026-12-28T10:00:02.000Z",
    "feedbackId": "01000157c44f053b-61b59c11-9236-11e6-8f96-7be8aexample-000000"
  },
  "mail": {
    "timestamp": "2026-12-28T10:00:01.000Z",
    "messageId": "0100018b-8f2c-4f1e-9c0a-EXAMPLE000001-000000",
    "source": "noreply@example.com",
    "destination": ["jane@example.com"]
  }
}
```

**SES event mapping** (`provider = "ses"`; `provider_event_id` = SNS `MessageId`; correlation: `delivery.send_ledger.provider_message_id = mail.messageId`):

| SES type (`eventType`/`notificationType`) | `provider_events.event_type` | Ledger `status` | `status_reason` | Suppression (`delivery.suppressions`) | Outbound event |
|---|---|---|---|---|---|
| `Delivery` | `delivered` | `delivered` (if current is `queued`/`sending`/`accepted`/`delivered`) | — | none | `message.delivered` |
| `Bounce` with `bounceType = "Permanent"` | `bounced` | `bounced` | `bounce` | channel `email`, reason `bounce` | `message.bounced` |
| `Bounce` with `bounceType = "Transient"` or `"Undetermined"` | `bounced` | `failed` | `soft_bounce` | none | `message.failed` |
| `Complaint` | `complained` | `bounced` | `complaint` | channel `email`, reason `complaint` | `message.bounced` (`bounce_type: "Complaint"`) |
| `Reject` | `failed` | `failed` | `provider_rejected` | none | `message.failed` |
| `Rendering Failure` | `failed` | `failed` | `template_render_error` | none | `message.failed` |
| `DeliveryDelay` | `undelivered` | unchanged | — | none | none |
| `Send` | not persisted (log only) | unchanged | — | none | none |
| `Open` | `opened` | `opened` (if `delivered`) | — | none | none |
| `Click` | `clicked` | `clicked` (if `delivered`) | — | none | none |
| `Subscription` | not persisted (log only) | unchanged | — | none | none |

Every mapped event is stored in `delivery.provider_events` with `provider = "ses"`, `provider_event_id` = SNS `MessageId`, `provider_message_id = mail.messageId`, `event_type` from the table, `occurred_at` = event timestamp, `payload` = PII-stripped normalized payload, `payload_sha256` = SHA-256 of the raw envelope. When no ledger row matches `mail.messageId`, the event is still stored and the adapter resolves the recipients (`mail.destination[]` / `bouncedRecipients[].emailAddress`) by recipient hash to apply suppression. Permanent bounces and complaints also exit open journey runs (reason `suppressed`) and emit `message.bounced`. Multiple recipients may arrive in one notification: process each recipient.

**Curl example** (Signature is illustrative; real calls are signed by SNS):

```bash
curl -sS -X POST http://localhost:8080/webhooks/providers/ses \
  -H "Content-Type: text/plain; charset=UTF-8" \
  -H "x-amz-sns-message-type: Notification" \
  -H "x-amz-sns-message-id: 22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324" \
  --data-binary '{
    "Type": "Notification",
    "MessageId": "22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324",
    "TopicArn": "arn:aws:sns:us-east-1:123456789012:openengage-ses-events",
    "Message": "{\"eventType\":\"Delivery\",\"delivery\":{\"timestamp\":\"2026-12-28T10:00:03.000Z\",\"recipients\":[\"jane@example.com\"]},\"mail\":{\"messageId\":\"0100018b-8f2c-4f1e-9c0a-EXAMPLE000001-000000\",\"destination\":[\"jane@example.com\"]}}",
    "Timestamp": "2026-12-28T10:00:03.000Z",
    "SignatureVersion": "1",
    "Signature": "EXAMPLEw6JRN...",
    "SigningCertURL": "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-f3ecfb7224c7233fe7bb5f59f96de52f.pem",
    "UnsubscribeURL": "https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=arn:aws:sns:us-east-1:123456789012:openengage-ses-events:c9135db0-26c4-47ec-8998-413945fb5a96"
  }'
```

```
HTTP/1.1 200 OK
Content-Length: 0
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5
```

### 13.2 `POST /webhooks/providers/twilio`

**Required Content-Type:** `application/x-www-form-urlencoded` (else `415 unsupported_media_type`).

**Twilio form fields** (Context7 `/websites/twilio`, https://www.twilio.com/docs/messaging/guides/webhook-request and https://www.twilio.com/docs/messaging/api/message-resource):

| Field | Type | Notes |
|---|---|---|
| `MessageSid` | string | 34-char SID; primary correlation key to `send_ledger.provider_message_id` |
| `SmsSid`, `SmsMessageSid` | string | Deprecated aliases of `MessageSid` |
| `AccountSid` | string | Twilio account SID |
| `MessagingServiceSid` | string | Optional |
| `From` | string | Sender phone number (E.164) |
| `To` | string | Recipient phone number (E.164) |
| `Body` | string | Present for inbound messages; up to 1,600 chars |
| `MessageStatus` | string | Current status (see mapping) |
| `SmsStatus` | string | Legacy alias of `MessageStatus` |
| `ErrorCode` | string | Present when `MessageStatus` is `failed` or `undelivered` |
| `NumSegments` | string | Number of SMS segments |
| `NumMedia` | string | Number of media items |
| `RawDlrDoneDate` | string | `YYMMDDhhmm` for delivered/undelivered SMS |
| `ApiVersion` | string | e.g. `2010-04-01` |

Twilio may add parameters without notice; verification must include **all** received POST parameters.

**Exact verification algorithm** (https://www.twilio.com/docs/usage/security):

1. URL = the exact public URL Twilio called: `OPENENGAGE_PUBLIC_BASE_URL` + `/webhooks/providers/twilio` (include query string if present).
2. Sort all POST form parameters alphabetically by name (case-sensitive), and append `name + value` with no delimiters to the URL:
   `stringToSign = url + concat(sorted(params).map(p => p.name + p.value))`.
3. `expected = base64(HMAC_SHA1(key = TWILIO_AUTH_TOKEN, msg = UTF8(stringToSign)))`.
4. Compare `expected` with the `X-Twilio-Signature` header using constant-time comparison. Mismatch/missing → `401 invalid_signature`, nothing persisted.
5. If `TWILIO_AUTH_TOKEN` is not configured → `503 service_unavailable`.
6. Persist in one transaction and return `200` with an empty body.

**Twilio status mapping** (`provider = "twilio"`; `provider_event_id = MessageSid + ":" + MessageStatus`; correlation: `send_ledger.provider_message_id = MessageSid`):

| `MessageStatus` (or `SmsStatus`) | `provider_events.event_type` | Ledger `status` | `status_reason` | Outbound event |
|---|---|---|---|---|
| `accepted`, `scheduled`, `queued` | not persisted (log only) | unchanged | — | none |
| `sent` | not persisted (log only) | `accepted` (only if current is `queued`/`sending`) | — | `message.sent` (once) |
| `delivered` | `delivered` | `delivered` | — | `message.delivered` |
| `read` | not persisted (log only) | unchanged (`delivered`) | — | none |
| `undelivered` | `undelivered` | `failed` | `provider_undelivered` | `message.failed` |
| `failed` | `failed` | `failed` | `provider_failed` | `message.failed` |
| `canceled` | `failed` | `failed` | `provider_cancelled` | `message.failed` |
| `partially_delivered` | `failed` | `failed` | `provider_partially_delivered` | `message.failed` |

When `ErrorCode` is present it is stored in `send_ledger.metadata.twilio_error_code` and in `provider_events.payload.error_code`. Status callbacks never move a ledger row backwards.

**Inbound opt-out / opt-in keywords** (when `Body` is present):

| `Body` (trimmed, case-insensitive, exact token) | Action |
|---|---|
| `STOP`, `STOPALL`, `UNSUBSCRIBE`, `CANCEL`, `END`, `QUIT` | Upsert suppression `channel = "sms"`, `reason = "twilio_opt_out"`, `source = "provider"`; `provider_events.event_type = "unsubscribed"`; exit open runs with reason `suppressed` |
| `START`, `UNSTOP` | Remove the active `twilio_opt_out` suppression for that profile; record an audit entry `suppression.deleted` (no provider event needed) |

**Curl example** (with `TWILIO_AUTH_TOKEN=12345`; the signature below is the exact HMAC-SHA1 of this URL + sorted params):

```bash
curl -sS -X POST http://localhost:8080/webhooks/providers/twilio \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -H "X-Twilio-Signature: ixTHpbxREJ3bEFZvoti4UBuQN1A=" \
  --data-urlencode "AccountSid=ACaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" \
  --data-urlencode "ApiVersion=2010-04-01" \
  --data-urlencode "From=+15558675310" \
  --data-urlencode "MessageSid=SMaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" \
  --data-urlencode "MessageStatus=delivered" \
  --data-urlencode "SmsSid=SMaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" \
  --data-urlencode "SmsStatus=delivered" \
  --data-urlencode "To=+14017122661"
```

```
HTTP/1.1 200 OK
Content-Length: 0
X-Request-Id: 0194b2c3-d4e5-7f6a-8b9c-d0e1f2a3b4c5
```

(The signature corresponds to the URL `https://engage.example.com/webhooks/providers/twilio`; local requests are verified against `OPENENGAGE_PUBLIC_BASE_URL` + path, so set it to the URL Twilio was configured with.)

### 13.3 Unsubscribe

Email templates get `{{ unsubscribe_url }}` = `{OPENENGAGE_PUBLIC_BASE_URL}/unsubscribe/{token}`. The token is `base64url(payload) + "." + base64url(HMAC_SHA256(key = OPENENGAGE_UNSUBSCRIBE_SECRET, msg = base64url(payload)))` where `payload` is JSON `{"user_id","channel":"email","purpose":"marketing","exp":<unix seconds>}`; tokens expire after 30 days.

| Endpoint | Behaviour |
|---|---|
| `GET /unsubscribe/{token}` | Validates the token and returns a `200 text/html` confirmation page. **No mutation.** |
| `POST /unsubscribe/{token}` | Accepts `Content-Type: application/x-www-form-urlencoded` with `List-Unsubscribe=One-Click` (RFC 8058). Validates the token, then: records consent `(email, marketing) = denied` with `source = "system"`, inserts suppression channel `email` / reason `unsubscribe` / source `system`, exits open runs for the user with reason `unsubscribed`, emits `journey.exited`, returns `200 text/plain` body `unsubscribed`. |

Errors: bad/expired token → `400 invalid_payload` with `code: "invalid_unsubscribe_token"`; erased user → `410 user_erased`; repeat unsubscribe is idempotent (`200`). Outbound email includes `List-Unsubscribe: <{{unsubscribe_url}}>` and `List-Unsubscribe-Post: List-Unsubscribe=One-Click`.

```bash
curl -sS -X POST "http://localhost:8080/unsubscribe/eyJ3b3Jrc3BhY2VfaWQiOiIuLi4ifQ.5b9e2f7a1c3d4e6f8091a2b3c4d5e6f7a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  --data "List-Unsubscribe=One-Click"
```

```
unsubscribed
```

### 13.4 Provider send APIs (adapter contract)

| Provider | API | Request | Auth | Response → ledger | Error mapping |
|---|---|---|---|---|---|
| Amazon SES | `SendEmail`, API v2: `POST https://email.<region>.amazonaws.com/v2/email/outbound-emails` (Context7 `/websites/aws_amazon_ses`, https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html) | JSON: `FromEmailAddress`, `Destination.ToAddresses`, `Content.Simple.Subject.Data`, `Content.Simple.Body.{Html,Text}.Data`, `ConfigurationSetName`, `EmailTags`, custom `List-Unsubscribe` headers | AWS credential chain (env/SDK) | `200` `{"MessageId": "..."}` → `send_ledger.provider_message_id` | `TooManyRequestsException` / HTTP 429 → `provider_rate_limited`, retry with `Retry-After`/backoff; HTTP 5xx or network → retry; `MessageRejectedException` → `failed` / `provider_rejected`; `AccountSuspendedException`, `SendingPausedException`, `MailFromDomainNotVerifiedException` → `failed` (`provider_rejected`) and no blind retry |
| Twilio | Messages API: `POST https://api.twilio.com/2010-04-01/Accounts/{AccountSid}/Messages.json` (Context7 `/websites/twilio`, https://www.twilio.com/docs/messaging/api/message-resource) | Form: `From`, `To`, `Body`, `StatusCallback={OPENENGAGE_PUBLIC_BASE_URL}/webhooks/providers/twilio` | HTTP Basic `AccountSid:AuthToken` | `201` JSON `{"sid":"SM…","status":"queued",…}` → `send_ledger.provider_message_id = sid` | HTTP 429 / error `20429` → `provider_rate_limited`, retry with `Retry-After`/backoff; HTTP 5xx/network → retry; `21211` (invalid To) → `failed` / `provider_rejected`; error `21610` (recipient unsubscribed) → `failed` / `recipient_suppressed` + suppression `twilio_opt_out` |

Provider HTTP calls happen **outside** the database transaction; the ledger result update is conditional on the delivery lease (fencing) and the ledger state. An ambiguous timeout leaves the row in `sending` and is reconciled by the reconciler or the provider callback; it is never blindly re-sent (invariant I3).

---

## 14. Rate limits and quotas
### 14.1 Mechanism
Rate limits and quotas are enforced with Postgres time-bucketed counter rows (`1s`, `1m`, `1h`) in `app.usage_counters` (`counter_key, bucket_kind, bucket_start, shard, user_id, value, expires_at`), hot keys sharded across 10–100 rows, using atomic `INSERT … ON CONFLICT DO UPDATE` (`00-SPEC-INDEX.md` §1; `FINAL-ACTION-PLAN.md` §3.3; `04-security-and-reliability.md` §8).
There is no Redis/Valkey in v0.1.
Counters are single-instance; every request authenticated by an API key counts against the instance buckets.
Limits are evaluated **before** the handler runs (request-rate) and inside the ingest transaction (event-rate, with the accepted event count); an exceeded limit returns `429` and the work is not performed.
A request is never silently dropped.
If the counter upsert fails, the API fails closed with `503 service_unavailable` and `Retry-After: 5`.
### 14.2 Headers and 429 behaviour
| Header | When | Value |
|---|---|---|
| `X-RateLimit-Limit` | Every rate-limited response | Limit of the tightest applicable bucket for this request |
| `X-RateLimit-Remaining` | Every rate-limited response | Remaining capacity in that bucket after this request (≥ 0) |
| `X-RateLimit-Reset` | Every rate-limited response | Unix epoch seconds when that bucket resets |
| `Retry-After` | Only `429` | Integer seconds (≥ 1) until the earliest exhausted bucket has capacity |
On `429`:
- Body is Problem Details (§2.1) with `code: "rate_limited"` (request-rate or event-rate buckets) or `code: "quota_exceeded"` (monthly event quota).
- The client must wait `Retry-After` seconds.
Clients must not drop events; the JS SDK pauses and retries (§5.1), server SDK clients back off.
- No partial work is acknowledged before the limit check.
Batch requests that exceed event quota are rejected whole (no partial batch insert).
- Duplicate events (dedupe hit) count 0 accepted events but 1 request.
### 14.3 Per-endpoint limits (defaults)
Global per-key cap: `api.requests_per_minute = 600` on all authenticated endpoints; per-endpoint limits apply in addition and the tightest bucket wins.
| Scope | Endpoints | Limit (single-instance unless noted) |
|---|---|---|
| `ingest.single` | `POST /v1/identify`, `/v1/track`, `/v1/page`, `/v1/screen`, `/v1/group`, `/v1/alias` | 1,200 requests/min **and** event quota 5,000/s, 300,000/min, 3,600,000/h |
| `ingest.batch` | `POST /v1/batch` | 120 requests/min **and** event quota (per event in the batch) |
| `profiles.read` | `GET /v1/profiles/{user_id}`, `GET /v1/profiles/{user_id}/events` | 600 requests/min |
| `profiles.write` | `POST /v1/profiles/merge`, `POST /v1/profiles/merges/{merge_id}/unmerge`, `POST /v1/profiles/{user_id}/suppress`, `POST /v1/profiles/{user_id}/consents`, `POST /v1/profiles/{user_id}/export` | 120 requests/min |
| `profiles.delete` | `DELETE /v1/profiles/{user_id}` | 60 requests/min |
| `consents.read` | `GET /v1/profiles/{user_id}/consents` | 600 requests/min |
| `segments.read` | `GET /v1/segments`, `GET /v1/segments/{segment_id}`, `GET /v1/segments/{segment_id}/members` | 600 requests/min |
| `segments.write` | `POST/PATCH/DELETE /v1/segments…` | 60 requests/min |
| `segments.preview` | `POST /v1/segments/{segment_id}/preview` | 60 requests/min |
| `segments.members.upload` | `POST /v1/segments/{segment_id}/members` | 20 requests/min |
| `segments.snapshot` | `POST /v1/segments/{segment_id}/snapshot` | 20 requests/min |
| `segments.reconcile` | `POST /v1/segments/{segment_id}/reconcile` | 20 requests/min |
| `segments.export` | `POST /v1/segments/{segment_id}/export`, `GET /v1/segments/{segment_id}/export/{export_id}` | 20 requests/min |
| `journeys.read` | `GET /v1/journeys`, `GET /v1/journeys/{journey_id}`, `GET /v1/journeys/{journey_id}/runs`, `GET /v1/journey-runs/{run_id}` | 600 requests/min |
| `journeys.write` | `POST/PUT /v1/journeys`, `POST /v1/journeys/{journey_id}/activate`, `POST /v1/journeys/{journey_id}/pause` | 60 requests/min |
| `journeys.validate` | `POST /v1/journeys/{journey_id}/validate` | 120 requests/min |
| `journeys.trigger` | `POST /v1/journeys/{journey_id}/trigger` | 600 requests/min |
| `journey_runs.cancel` | `POST /v1/journey-runs/{run_id}/cancel` | 120 requests/min |
| `templates.read` | `GET /v1/templates`, `GET /v1/templates/{template_id}` | 600 requests/min |
| `templates.write` | `POST /v1/templates` | 60 requests/min |
| `templates.preview` | `POST /v1/templates/{template_id}/preview` | 120 requests/min |
| `messages.send` | `POST /v1/messages/send` | 300 requests/min |
| `messages.read` | `GET /v1/messages` | 600 requests/min |
| `destinations.read` | `GET /v1/destinations`, `GET /v1/destinations/{destination_id}`, `GET /v1/destinations/{destination_id}/deliveries` | 600 requests/min |
| `destinations.write` | `POST/PATCH/DELETE /v1/destinations…` | 60 requests/min |
| `destinations.test` | `POST /v1/destinations/{destination_id}/test` | 20 requests/min |
| `destinations.replay` | `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay` | 20 requests/min |
| `privacy.erasure.create` | `POST /v1/privacy/erasure`, `DELETE /v1/profiles/{user_id}` | 60 requests/min |
| `privacy.read` | `GET /v1/privacy/erasure`, `GET /v1/privacy/erasure/{request_id}` | 600 requests/min |
| `privacy.retention.purge` | `POST /v1/privacy/retention/purge` | 6 requests/min |
| `exports.download` | `GET /v1/exports/{export_id}` | 120 requests/min |
| `admin.read` | `GET /v1/limits`, `GET /v1/usage`, `GET /v1/audit-log`, `GET /openapi.json`, `GET /metrics` | 600 requests/min |
| `health.read` | `GET /healthz`, `GET /readyz` | 6,000 requests/min |
| `webhooks.provider` | `POST /webhooks/providers/ses`, `POST /webhooks/providers/twilio` | 6,000 requests/min per provider account (invalid signatures 100 requests/min per client IP) |
| `unsubscribe` | `GET/POST /unsubscribe/{token}` | 300 requests/min per instance |
| Auth failures | all authenticated endpoints | 20 failed authentications / 5 min per API key prefix; 100 / 5 min per client IP; 10 failed console logins / 5 min per (email) |
### 14.4 Single-instance defaults and `/v1/limits` mapping
`GET /v1/limits` returns the effective values (single-instance overrides in `app.limits`/`app.settings` are applied).
Each value maps to a runtime constant or environment variable:
| `/v1/limits` path | Runtime constant / env var | Default |
|---|---|---|
| `ingest.max_request_bytes` | `OPENENGAGE_INGEST_MAX_REQUEST_BYTES` | 32768 |
| `ingest.max_batch_request_bytes` | `OPENENGAGE_INGEST_MAX_BATCH_BYTES` | 512000 |
| `ingest.max_event_bytes` | `OPENENGAGE_INGEST_MAX_EVENT_BYTES` | 32768 |
| `ingest.max_batch_events` | `OPENENGAGE_INGEST_MAX_BATCH_EVENTS` | 2500 |
| `ingest.max_message_id_length` | `MaxMessageIDLen` | 100 |
| `ingest.max_identity_length` | `MaxIdentityLen` | 256 |
| `ingest.max_event_type_length` | `MaxEventTypeLen` | 100 |
| `ingest.dedupe_window_seconds` | `OPENENGAGE_INGEST_DEDUPE_TTL` | 86400 (24h; 1h–168h) |
| `ingest.events_per_second` | `OPENENGAGE_INGEST_EVENTS_PER_SECOND` | 5000 |
| `ingest.events_per_minute` | `OPENENGAGE_INGEST_EVENTS_PER_MINUTE` | 300000 |
| `ingest.events_per_hour` | `OPENENGAGE_INGEST_EVENTS_PER_HOUR` | 3600000 |
| `ingest.single_requests_per_minute` | `OPENENGAGE_INGEST_REQUESTS_PER_MINUTE` | 1200 |
| `ingest.batch_requests_per_minute` | `OPENENGAGE_INGEST_BATCH_REQUESTS_PER_MINUTE` | 120 |
| `api.requests_per_minute` | `OPENENGAGE_API_REQUESTS_PER_MINUTE` | 600 |
| `admin.max_json_body_bytes` | `OPENENGAGE_MAX_JSON_BODY_BYTES` | 1048576 |
| `admin.max_journey_body_bytes` | `OPENENGAGE_JOURNEY_MAX_BODY_BYTES` | 262144 |
| `admin.static_members_csv_bytes` | `OPENENGAGE_STATIC_MEMBERS_CSV_MAX_BYTES` | 5242880 |
| `admin.static_members_max_rows` | `OPENENGAGE_STATIC_MEMBERS_MAX_ROWS` | 100000 |
| `admin.page_default` | `DefaultPageLimit` | 50 |
| `admin.page_max` | `MaxPageLimit` | 200 |
| `retention.raw_events_days` | `OPENENGAGE_RAW_RETENTION_DAYS` | 30 (min 7, max 90) |
| `retention.provider_events_days` | `OPENENGAGE_PROVIDER_EVENTS_RETENTION_DAYS` | 30 |
| `retention.closed_runs_days` | `OPENENGAGE_CLOSED_RUN_RETENTION_DAYS` | 90 |
| `retention.dlq_days` | `OPENENGAGE_DLQ_RETENTION_DAYS` | 14 |
| `retention.export_files_days` | `OPENENGAGE_EXPORT_RETENTION_DAYS` | 7 |
| `webhooks.max_destinations` | `MaxDestinations` | 50 |
| `webhooks.timeout_ms` | `OPENENGAGE_WEBHOOK_TIMEOUT_MS` | 5000 |
| `webhooks.timeout_max_ms` | `MaxWebhookTimeoutMS` | 30000 |
| `webhooks.max_attempts` | `OPENENGAGE_WEBHOOK_MAX_ATTEMPTS` | 8 |
| `webhooks.default_max_concurrency` | `DefaultWebhookConcurrency` | 5 |
| `webhooks.retry_backoff_seconds` | `WebhookBackoffSeconds` | `[5, 30, 120, 600, 3600, 21600, 86400]` |
| `rules.max_depth` | `MaxRuleDepth` | 8 |
| `rules.max_nodes` | `MaxRuleNodes` | 100 |
| `rules.max_children_per_group` | `MaxRuleChildren` | 20 |
| `rules.max_event_predicates` | `MaxEventPredicates` | 20 |
| `rules.max_attribute_predicates` | `MaxAttributePredicates` | 50 |
| `rules.max_in_values` | `MaxInValues` | 100 |
| `rules.max_window_days` | `MaxWindowDays` | 90 |
| `journeys.min_ab_variants` | `MinABVariants` | 2 |
| `journeys.max_ab_variants` | `MaxABVariants` | 4 |
| `journeys.max_nodes` | `MaxJourneyNodes` | 50 |
| `journeys.max_edges` | `MaxJourneyEdges` | 100 |
| `entities.max_segments` | `MaxSegments` | 1000 |
| `entities.max_journeys` | `MaxJourneys` | 500 |
| `entities.max_templates` | `MaxTemplates` | 1000 |
| `entities.max_destinations` | `MaxDestinations` | 50 |
| `quotas.monthly_events` | `OPENENGAGE_MONTHLY_EVENT_QUOTA` | 3000000000 (per instance per UTC calendar month) |
The CI test `limits-registry` compares every constant above against the registry served by `/v1/limits` so code and contract cannot drift.
### 14.5 Quotas
- **Event quotas:** per-section second/minute/hour buckets as above plus a monthly event quota (`quotas.monthly_events`, default 3,000,000,000 events per instance per UTC calendar month).
Exceeding any bucket returns `429 quota_exceeded` with `Retry-After` equal to the seconds until the limiting bucket resets (for the monthly bucket, seconds until the next UTC month start).
Usage is visible in `GET /v1/usage` (`monthly_event_quota`, `monthly_event_quota_remaining`).
- **Send quotas:** not a billing quota in v0.1; provider rate limits are handled by `SendPolicyGate` step 6 and `ChannelAdapter` retries (§9.4, §13.4).
- **Single-instance overrides:** rows in `app.limits` (`limit_key, limit_value`) override defaults; `GET /v1/limits` shows effective values.
---

## 15. Versioning, compatibility, deprecation and unknown fields

### 15.1 Versioning

- The API is versioned in the URL path: `/v1`. There is no header-based *API* version negotiation. The single additive exception is batch-receipt negotiation (A01): `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch` opts the *response receipt* into `receipt_version: 2` + `results[]` (§2.4); absent the header the v1 receipt is unchanged, and single ingest endpoints never negotiate.
- `GET /openapi.json` serves the OpenAPI 3.1.0 document for `v1` (`info.version: "0.1.0"`). It is generated at build time from `crates/contracts` and embedded in the binary; its bytes are the contract.
- The ingest wire shape (camelCase Segment-compatible) is frozen within `v1`.

### 15.2 Compatibility rules within `/v1`

| Change | Allowed in v1? | Rule |
|---|---|---|
| Add a new endpoint | Yes | Additive |
| Add an optional request field | Yes | Server ignores when absent; old clients unaffected |
| Add a response field | Yes | Clients must ignore unknown response fields |
| Add a new error `code` for a new condition | Yes | Existing codes keep their meaning |
| Add a new enum value to a response enum | Yes | Clients must treat unknown enum values tolerantly |
| Add an opt-in negotiated response extension (e.g. batch `receipt_version: 2` + `results[]` behind `X-OpenEngage-Receipt-Version: 2`) | Yes | Header-gated and additive: unnegotiated responses byte-shape-unchanged; old SDK queues and old parser paths keep working; a negotiated client accepts the unnegotiated shape only as a valid v1 fallback when both `receipt_version` and `results` are absent, and treats a malformed v1 fallback or partial/wrong v2 shape as ambiguous, dropping no rows (§2.4) |
| Add an optional property / new event to the SDK event catalog (`event-catalog.json`) | Yes (catalog minor) | Additive catalog change; previous `schema_version` envelopes remain readable and emittable for the compat window named in the event's `migration` note |
| Remove/rename/retype a catalog property, change a catalog trigger or dedup key, change the financial money shape | **No** (catalog minor) | New per-event `schema_version` + tested compat/read alias where a legacy shape exists (e.g. legacy `order_completed.total` — alias planned, not yet implemented); no silent reinterpretation of queued envelopes |
| Remove/rename a request or response field, change a type or the meaning of a status code | **No** | Requires `/v2` |
| Tighten validation on an existing optional field | **No** | Requires `/v2` |
| Change the HMAC string-to-sign or webhook envelope | **No** | New version field/header would be added and old scheme kept for at least 12 months |

### 15.3 Deprecation policy

- Breaking changes require a new major path (`/v2`). `v1` remains supported for at least **12 months** after `/v2` reaches general availability.
- Deprecated endpoints/fields are marked in OpenAPI (`deprecated: true`) and responses carry `Deprecation` (RFC 9745 date, e.g. `Deprecation: @1798761600`) and `Sunset` (RFC 8594 HTTP-date, e.g. `Sunset: Thu, 31 Dec 2026 23:59:59 GMT`) headers. (Context7 `/websites/rfc-editor_rfc`, https://www.rfc-editor.org/rfc/rfc9745.html and https://www.rfc-editor.org/rfc/rfc8594.html)
- Deprecated behaviour must keep working unchanged until the `Sunset` date.
- v0.1 has no deprecated endpoints or fields.

### 15.4 Unknown fields

| Location | Behaviour |
|---|---|
| Admin request body (any `/v1/*` non-ingest endpoint) | Unknown field → `422 invalid_payload` with one `errors[]` entry per unknown field (`field` = field name, `message` = `"unknown field"`) |
| Ingest request body, top level | Unknown top-level fields are ignored (Segment compatibility). Known Segment fields not used in v0.1 (`integrations`, `sentAt`, `version`, `channel`, `context.*`) are accepted |
| Ingest `properties`, `traits`, `context` | Stored verbatim (permissive default). Strict event schema opt-in validates `properties` against JSON Schema 2020-12 and quarantines violations (§4.10) |
| Query parameters | Unknown query parameters are ignored on all endpoints |
| Response bodies | Clients must ignore unknown fields |
| Webhook outbound payloads | Consumers must ignore unknown fields |

### 15.5 OpenAPI artifact

- Location: `GET /openapi.json` (unauthenticated, `application/json`, OpenAPI 3.1.0).
- Source of truth: `crates/contracts` generates the OpenAPI 3.1 document and JSON Schema 2020-12 request schemas; the server embeds the artifact at build time and serves identical bytes.
- The document includes `securitySchemes`: `bearerAuth` (`{type: "http", scheme: "bearer"}`) and `writeKey` (`{type: "apiKey", in: "header", name: "X-Write-Key"}`), plus component schemas for every object in §3, rule IR v1 (§7.1), and journey definition (§8).
- No GraphQL or gRPC surface exists in v0.1.

---

## 16. Cross-document references

| Document | What this spec depends on / hands to it |
|---|---|
| `docs/specs/00-SPEC-INDEX.md` | Authoritative scope lock, API surface (§5), status codes, naming conventions, latency targets (§7), table list (§6). Every endpoint in §5 is specified here; the endpoints added beyond §5 are listed in §17. |
| `docs/specs/02-database-schema.sql` | Authoritative DDL; every JSON field in §3 matches its column names (derived fields are marked). §3.16 maps each API object to tables/columns. Tables this spec relies on that exist in the DDL: `app.idempotency_keys` (added by reconciliation R1), `app.import_jobs`, `app.import_files`, `app.import_errors`, `events.event_quarantine`, `events.event_schemas`, `identity.key_destruction_ledger`, `delivery.outbound_webhook_events`, `analytics.export_jobs`. The `app.api_keys.scopes` CHECK allows exactly the 5 scopes in §1.3 (§17 item 2). |
| `docs/specs/02-schema-notes.md` | Rationale for partitioning/retention, identity merge/deterministic merge/quarantine, unmerge provenance, erasure cascade, and PII vault key hierarchy. The API-visible merge semantics are in §4.1 and §6.4–6.5. |
| `docs/specs/03-migration-and-import.md` | Bulk CSV/NDJSON import and provider mapping presets are owned there, including the Import endpoint contracts (`/v1/imports*`, now listed in `00-SPEC-INDEX.md` §5 and this spec's §1.1 inventory). Static segment CSV upload (§7.4.8) uses the same per-record `errors[]` shape as batch ingest (§2.4). |
| `docs/specs/04-security-and-reliability.md` | API key hashing, API key hashing, the 5 scopes and role bundles, single-tenant scoping, PII vault/master key, key-destruction ledger outside backups, SSRF-safe destination URL checks, HMAC secret handling, rate-limit counter design, provider signature verification secrets, erasure/DSAR behaviour, and canaries. This document's §1, §2 and §6–§11 follow that spec's shared conventions. Remaining differences are listed in §17. |
| `docs/specs/06-test-strategy.md` | Contract tests against real Segment browser + Node SDK payloads; batch per-record error tests; SDK offline-queue/ordering tests; duplicate-send chaos test; webhook retry/DLQ/replay tests; provider webhook signature tests; single-tenant suite; `/v1/limits` registry drift test. |
| `docs/cards/CARD-*.md` | Cards referencing endpoints must use the exact paths, field names, status codes and error codes from this document; they must not restate fields differently. |

---

## 17. Open questions and cross-document items for the orchestrator

All 21 items below were reconciled on 2026-12-28; rulings R1–R11 and verification commands are recorded in `docs/specs/06-reconciliation-log.md`.

1. **Missing table in `02-database-schema.sql`:** this contract requires `app.idempotency_keys` (§1.6) for server-side `Idempotency-Key` replay on admin writes. **RESOLVED:** `app.idempotency_keys` is defined in `02-database-schema.sql` (R1).
2. **`app.api_keys.scopes` CHECK:** RESOLVED (single-tenant reset) — `02-database-schema.sql` allows exactly the 5 scopes of §1.3 (`ingest:write`, `admin`, `import:manage`, `privacy:erase`, `read`); any document listing the former 27-scope set is stale (see §16 cross-file list).
3. **Endpoints added beyond `00-SPEC-INDEX.md` §5** to complete required flows: `GET /v1/profiles/{user_id}/export/{export_id}`, `GET /v1/segments/{segment_id}/export/{export_id}`, `GET /v1/exports/{export_id}`, `GET /v1/destinations/{destination_id}/deliveries`, `POST /v1/destinations/{destination_id}/deliveries/{delivery_id}/replay`, `GET /unsubscribe/{token}`, `POST /unsubscribe/{token}`. **RESOLVED:** all added to `00-SPEC-INDEX.md` §5 (R9), together with the import endpoints (`/v1/imports*`).
4. **Segment SDK auth compatibility:** Segment's own HTTP API uses HTTP Basic with the write key; `00-SPEC-INDEX.md` §4 locks auth to `Authorization: Bearer` or `X-Write-Key`. **RESOLVED (R11):** ingest endpoints also accept `Authorization: Basic base64(<write_key>:)`; documented in §1.3, `00-SPEC-INDEX.md` §4, and `04-security-and-reliability.md` §2.1.
5. **`freshness_slo` shape:** §3.3 aligns to `02-database-schema.sql` (`segments.segment_defs.freshness_slo interval`, default `interval '5 seconds'`), represented as the duration string `"5s"`; the aggregate/absence worst-case `60s` is documented but not part of the field. **RESOLVED:** canonical JSON serialization is the string `"5s"`; 06-test-strategy.md uses `"5s"` and `02-schema-notes.md` §12 item 4 records the same.
6. **Consent channel set:** aligned to `02-database-schema.sql` `identity.consents.channel` = `email | sms | webhook`. `ActivationPolicyGate` uses `(channel="webhook", purpose="analytics")` for destination deliveries (§10.4). **CONFIRMED:** this is the intended consent key for webhooks; no change.
7. **`consent_required` semantics:** synchronous `422 consent_required` on `POST /v1/messages/send`; asynchronous journey sends record `send_ledger.status = "suppressed"` with `status_reason = "consent_required"` instead of failing a request. **CONFIRMED**; no change.
8. **Destination API field names:** this spec uses the `delivery.destinations` column names `endpoint_url`, `event_types`, `concurrency_limit`, `max_attempts`. Some earlier drafts of `04-security-and-reliability.md` used `url`, `events`, `max_concurrency`. **RESOLVED:** DDL names win; 04, 05-ui-ux-and-sdks and 06-test-strategy use `endpoint_url`/`event_types`/`concurrency_limit`/`max_attempts`.
9. **`/v1/limits` shape and auth:** this spec follows the final `04-security-and-reliability.md` §8.1–§8.2 and `06-test-strategy.md` API-032: `GET /v1/limits` requires scope `read` and returns the nested LimitsResponse (§3.12). An earlier draft of 04 exposed a public flat registry (`{version, limits:[…]}`); that shape is **not** adopted. **CONFIRMED**; no change.
10. **Erasure vocabulary conflicts:** this spec follows `02-database-schema.sql`: statuses `pending | in_progress | completed | failed | cancelled`, reasons `user_request | legal | admin`, and the 9 step names `block_sends`, `destroy_dek`, `delete_identity_rows`, `delete_events`, `delete_delivery_rows`, `delete_analytics_rows`, `destination_delete`, `canary_reads`, `audit_bundle`. **RESOLVED:** `legal` was added to the DDL CHECK (R4); the union of reasons across 01/02/04/05 is `user_request`, `legal`, `admin` (`workspace_delete` removed with single-tenancy; historical only).
11. **Send-ledger vocabulary:** `delivery.send_ledger` uses `status` (values `queued | sending | accepted | delivered | opened | clicked | bounced | failed | suppressed | reconciled`) and `status_reason` (not `state`/`reason_code`). Some audit text says "claimed"; the DDL's initial status is `queued`. `GET /v1/messages` filters on `status` (not `state`). **RESOLVED:** `06-test-strategy.md` INT-092/INT-093 use `status`/`status_reason` and the `status` query param (R7).
12. **Provider webhook verification failure status:** `401 invalid_signature` (per §2.2 and `04-security-and-reliability.md` T-04); an earlier draft of 04 §8.8 said `403`. **RESOLVED:** 04 uses `401 invalid_signature`.
13. **`destination.test` event type:** a test-only envelope type used by `POST /v1/destinations/{destination_id}/test`, not part of the nine-type outbound catalogue. **CONFIRMED**; no change.
14. **Provider event ids:** SES uses the SNS `MessageId`; Twilio uses `MessageSid + ":" + MessageStatus` as `provider_event_id` for `provider_events` dedupe. **CONFIRMED**; no change.
15. **Rate-limit defaults:** §14.3/§14.4 mirror the `04-security-and-reliability.md` §8.2 per-endpoint table (ingest 1,200 req/min; 5,000 events/s and 300,000 events/min; admin read 600/min; etc.). The CI `limits-registry` test compares code constants with `crates/contracts/limits.json` and `/v1/limits`; all three must change together. **CONFIRMED**; no change.
16. **Template object vs 06-test-strategy INT-090:** `02-database-schema.sql` `delivery.templates` has one `body` column (plus `subject`, `from_email`, `from_name`, `reply_to`, `version`, `status`); this spec's Template object and preview response use `body`. **RESOLVED:** INT-090 already uses `body`; there are no `html`/`text` template fields in 05/06.
17. **HTML escaping of template output:** this spec and `06-test-strategy.md` INT-090 say HTML `{{ }}` is escaped by default with an idempotent `escape` filter; an earlier draft of `04-security-and-reliability.md` §6.6 said `{{ var }}` is inserted as-is and only `escape` escapes. **RESOLVED:** 04 §6.6 aligned to 01/06 (HTML body escaped by default, idempotent `escape`; SMS/subject plain text).
18. **Erasure canary field name:** this spec uses `canary_result` (the `identity.deletion_requests` column name) with keys `{profile_absent, events_count, pii_unreadable, sends_blocked}`. An earlier draft of `06-test-strategy.md` INT-100 called the field `canary`; `04-security-and-reliability.md` §5.4's illustrative `audit_bundle.canary_result` uses a different key set (`profile`, `identifiers`, `pii_vault`, …); the API field keeps the four keys above. **RESOLVED:** 06 INT-100 uses `canary_result`; 02-schema-notes §6.7 illustration renamed to `canary_result`; the API object keeps the four keys.
19. **DSAR bundle and `kind`:** this spec always returns `202` ExportInfo with `kind: "dsar_access"` (the `analytics.export_jobs.kind` CHECK value) and the bundle `{exported_at, user_id, profile, identifiers, events, consents, sends, erasure_requests, suppressions, segment_memberships, journey_runs}`. `04-security-and-reliability.md` §5.6 and `06-test-strategy.md` INT-102 call the kind `"dsar"`; only the `"dsar_access"` value satisfies the DDL. Extra bundle sections are additive. **RESOLVED:** 04 §5.6 and 06 INT-102/API-050 use `kind: "dsar_access"`.
20. **`06-test-strategy.md` INT-092/INT-093 expectations:** they use `state: "claimed"`, `reason_code`, `state` query param and `canary`; this spec uses the DDL names `status` (initial `queued`), `status_reason`, query param `status` and `canary_result`. **RESOLVED:** 06 updated to `status`/`status_reason`/`canary_result` (R7).
21. **Event `event_id` type:** `events.events.event_id` is `uuid NOT NULL` in `02-database-schema.sql`, so a non-UUID Segment `messageId` cannot be stored as `event_id`; this spec uses a generated UUID v7 `event_id` and stores the raw `messageId` in `events.events.message_id` (dedupe still honours `messageId`). **CONFIRMED**; no change.

---

## 18. Sources

All retrieval dates are **2026-12-28**. Context7 IDs are the exact library IDs passed to `query-docs`.

| Fact | Source (Context7 library ID and URL) |
|---|---|
| RFC 9457 Problem Details members, `application/problem+json`, `about:blank` | Context7 `/websites/rfc-editor_rfc` — https://www.rfc-editor.org/rfc/rfc9457.html |
| `Retry-After` header (delay-seconds and HTTP-date) | Context7 `/websites/rfc-editor_rfc` — https://www.rfc-editor.org/rfc/rfc9110.html |
| RFC 3339 date-time format and `Z` | Context7 `/websites/rfc-editor_rfc` — https://www.rfc-editor.org/rfc/rfc3339.html |
| HMAC definition | Context7 `/websites/rfc-editor_rfc` — https://www.rfc-editor.org/rfc/rfc2104.html |
| One-click unsubscribe headers `List-Unsubscribe` / `List-Unsubscribe-Post` | Context7 `/websites/rfc-editor_rfc` — https://www.rfc-editor.org/rfc/rfc8058.html (and RFC 2369) |
| `Deprecation` and `Sunset` headers | Context7 `/websites/rfc-editor_rfc` — https://www.rfc-editor.org/rfc/rfc9745.html and https://www.rfc-editor.org/rfc/rfc8594.html |
| Segment HTTP API limits (32 KB/request, 500 KB/batch, 32 KB/event, 2,500 events/batch, `messageId` < 100 chars); `/v1/batch` shape | Context7 `/websites/twilio_segment` — https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/http-api |
| Segment call common fields (`anonymousId`, `messageId`, `timestamp`, `context`, `integrations`, `channel`, `version`) | Context7 `/websites/twilio_segment` — https://www.twilio.com/docs/segment/connections/spec/common |
| Segment `identify`/`page`/`screen`/`group`/`alias` payloads (`traits`, `properties`, `name`, `groupId`, `previousId`) | Context7 `/websites/twilio_segment` — https://www.twilio.com/docs/segment/connections/spec/identify, .../page, .../screen, .../group and https://www.twilio.com/docs/segment/connections/sources/catalog/libraries/server/node |
| Liquid operators, tags and filters | Context7 `/websites/liquidjs` — https://liquidjs.com/tutorials/operators, https://liquidjs.com/tags/if, https://liquidjs.com/tags/for, https://liquidjs.com/filters/overview, https://liquidjs.com/filters/default |
| Amazon SES notification JSON (`notificationType`/`eventType`, `mail`, `bounce`, `complaint`, `delivery`) and examples | Context7 `/websites/aws_amazon_ses_dg` — https://docs.aws.amazon.com/ses/latest/dg/notification-contents.html, https://docs.aws.amazon.com/ses/latest/dg/notification-examples.html, https://docs.aws.amazon.com/ses/latest/dg/event-publishing-retrieving-sns-contents.html |
| Amazon SES v2 `SendEmail` endpoint and request shape | Context7 `/websites/aws_amazon_ses` — https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html |
| Amazon SNS HTTP notification JSON format, signature string-to-sign fields and SignatureVersion 1/2 | Context7 `/websites/aws_amazon_sns` — https://docs.aws.amazon.com/sns/latest/dg/http-notification-json.html, https://docs.aws.amazon.com/sns/latest/dg/sns-verify-signature-of-message-verify-message-signature.html |
| SES EventBridge event structure (`source: aws.ses`, `detail-type`, `detail` with `eventType`/`mail`) | Context7 `/websites/aws_amazon_ses_dg` — https://docs.aws.amazon.com/ses/latest/dg/monitoring-eventbridge.html |
| Twilio status callback form fields, standard request parameters, Message status values, `X-Twilio-Signature` algorithm | Context7 `/websites/twilio` — https://www.twilio.com/docs/messaging/guides/track-outbound-message-status, https://www.twilio.com/docs/messaging/guides/webhook-request, https://www.twilio.com/docs/messaging/api/message-resource, https://www.twilio.com/docs/usage/security |
| Repository scope, limits and invariants | `docs/specs/00-SPEC-INDEX.md`, `docs/research/audit/FINAL-ACTION-PLAN.md`, `docs/research/audit/03-stack-simplification.md`, `docs/research/audit/04-product-verdict.md`, `docs/research/05-MVP-AND-ROADMAP-V2.md` |

---

## 19. Dashboard parity additive endpoints (2026-12-29)

These console/dashboard endpoints are additive to the v1 contract; existing
endpoints and error shapes are unchanged.

| Method | Path | Auth | Notes |
|---|---|---|---|
| GET | `/console/nav` | console session / read key | Shell counts (`delivery_actionable`, `imports_actionable` or null when unreadable), worker readiness, configured channels and webhook destination summaries (endpoint display strips userinfo/query/fragment). |
| GET | `/console/profiles/{user_id}/inspector` | console session / read key | Bounded profile inspector JSON (`profile`, events, consents, sends). Returns `404 profile_not_found`, `410 user_erased` (with `erased: true`), `422 invalid_payload`. |
| POST | `/v1/profiles/{user_id}/tags` | `admin` + console CSRF when cookie-authenticated | Body `{tag}` or `{tags: [1..50]}`. Tags are additive/deduplicated and bounded to 50 per profile, 1-64 chars. `200 {user_id, added, tags}`; `404 profile_not_found`, `410 user_erased`, `422 invalid_payload`. Atomic with audit `profile.tagged`. |
| POST | `/v1/delivery-logs/discard` | `admin` + console CSRF when cookie-authenticated | Body `{reason, items:[{source:"webhook"|"send", id, reason?}]}` (1-100 items, nonblank reason ≤500 chars). Returns `200 {results:[{source,id,outcome,code?,detail?,disposition?}]}` where outcome is `discarded|already_discarded|not_eligible|not_found|error`; per-item failures never roll back successful siblings. Locked recheck in the same transaction as `delivery.operator_dispositions` + audit `delivery.discarded`; original record status is preserved. Active leases / non-terminal rows are rejected. Request/auth errors are `401/403/422`; internal item failures are per-item `error`. A discarded webhook is rejected by replay with `409 delivery_discarded`. |
| GET | `/v1/imports/presets` | `read` | Parsed catalog of the 15 embedded mapping presets grouped by provider/entity, with YAML, identifiers/attributes/events selectors and required-ID metadata. |
| POST | `/v1/imports/preview` | `read` | Body `{mapping, sample}` (sample ≤64 KiB). Uses the existing mapping parser; returns redacted bounded sample rows, target selectors, `unmapped_columns`/`unmapped_count`, `rows_mapped`/`rows_skipped`, required-ID checks and the canonical YAML/JSON round-trip. `422` carries field `errors[]`; oversize is `413 payload_too_large`. |
| PUT | `/console/limits` | owner console session + CSRF | Body `{key, value, expected_version}`; key must be one of the ingestion-enforced mutable limits, value integer `1..=1000000000`, `expected_version` non-negative (0 inserts). Optimistic concurrency returns `409 version_conflict` with current version on mismatch; success audits `limit.updated` and updates the value read by live ingestion admission. Environment-owned and settings-managed limits stay read-only. |

Dashboard read-only changes: profile directory filters accept validated
`consent_channel`, `consent_purpose`, `consent_status` and repeatable
`attr=key=value` chips applied before counts/pagination; delivery logs accept
`channel`, `response_code` (100-599), `retryable=true|false`, `status`,
`destination_id` and a signed time+ID cursor over the combined webhook/send
projection. Inspector payloads are allow-listed and masked server-side; raw
payloads and endpoint query strings are not serialized. Overview metrics use
UTC half-open windows and equal preceding windows with selected ranges
`1h|24h|7d|30d`.

---

## 20. Channel integrations (2026-12-30)

Provider-agnostic channel connections, routing and custom providers build on
the canonical `ChannelKind` values `email|sms|push|in_app|webhook`. The legacy
read-only alias `in_app_webhook` is accepted only on message/delivery-log read
filters (expanding to `in_app` + `webhook`) and rejected on all writes, routes,
templates and channel endpoints. Webhook remains outbound destinations/outbox
and is exposed in the summary through its bridge; direct sends support
`email|sms|push|in_app` only.

### 20.1 Endpoints

| Method | Path | Scope | Notes |
|---|---|---|---|
| GET | `/v1/channels` | `read` | Five-channel summary from persisted state only (no provider calls or per-request env reads). Response `{data:[row x5], summary:{channels_total,channels_connected,channels_needs_attention,channels_configured,channels_unverified,provider_channels_total,provider_channels_configured,provider_channels_verified}}`. `provider_channels_*` exclude built-in `in_app` and total `4` (email/SMS/push/webhook). Row keys: `channel,label,status,connected,configured,verified,test_passed,builtin,detail,connected_providers,active_connections,pending_connections,needs_attention,unverified_connections,total_connections,enabled_route_count,fallback_count,default_connection_id,default_connection_name,default_provider,default_credential_source,default_is_environment,default_last_test_status,default_last_tested_at,default_health_status,builtin_status,webhook_bridge`. `status` precedence: `builtin > connected > needs_attention > configured_unverified > not_configured`; `verified` requires a persisted passing test. |
| GET | `/v1/channels/{channel}/providers` | `read` | `{channel,channel_label,count,data:[manifest...]}` from builtin + active custom providers. Manifests include `provider_key,name,channel,source,logo,capabilities,auth_types,setup_fields,oauth,oauth_configured` and never secrets. |
| GET | `/v1/channels/{channel}/connections` | `read` | List non-secret connections; default excludes `disabled`, `?include_disabled=true` includes them. |
| POST | `/v1/channels/{channel}/connections` | `admin` | Body `{provider_key,name?,auth_type?,public_config?,credentials?}`. Starts `pending` (or `connected` where config-only); secret-like keys in `public_config` are stripped; built-in `openengage_in_app` / `signed_webhook` cannot be created. Returns `201` + `Location` with `{connection,routing,manifest,capabilities,callback_url}`. |
| GET | `/v1/channels/connections/{connection_id}` | `read` | Connection detail (same envelope); includes health/test metadata and `has_credentials` only. |
| PATCH | `/v1/channels/connections/{connection_id}` | `admin` | Body subset `{name,auth_type,public_config,credentials}`; credential keys merge and bump `secret_version`, clearing stale test/health evidence; channel/provider are immutable. Environment connections return `409 connection_read_only`. |
| DELETE | `/v1/channels/connections/{connection_id}` | `admin` | Deletes a database connection; environment connections return `409 connection_read_only`. |
| POST | `/v1/channels/connections/{connection_id}/test` | `admin` | Non-destructive probe/config check; no ledger row or customer send. Returns `200 {ok,capability,detail,latency_ms,checked_at,connection}`; provider runtime failures persist a failed test and return `200 {ok:false,...}`. `409 connection_not_found/disabled`, `422 test_unsupported_for_provider/provider_unsupported_capability`. |
| POST | `/v1/channels/connections/{connection_id}/disable` | `admin` | Sets `disabled` and clears route enabled/default state. |
| POST | `/v1/channels/connections/{connection_id}/enable` | `admin` | Re-enables with derived `connected|needs_attention|pending`; never auto-promotes a default route. |
| GET | `/v1/channels/{channel}/route` | `read` | `{channel,channel_label,default_connection_id,default,fallbacks,routes}`. |
| PUT | `/v1/channels/{channel}/route` | `admin` | Body `{default_connection_id,fallback_connection_ids}` atomically replacing the channel route. Defaults must be connected/healthy same-channel connections; duplicates/disabled/cross-channel targets are rejected; audit `route.updated`. |
| GET | `/v1/channels/custom-providers` | `read` | `{count,data}` declarative custom HTTP providers. |
| POST | `/v1/channels/custom-providers` | `admin` | Create declarative custom provider (`201 {provider}`); duplicate `409 custom_provider_exists`. |
| POST | `/v1/channels/custom-providers/validate` | `admin` | Validate draft definition through the shared SSRF/template/HMAC validator without persisting. |
| GET | `/v1/channels/custom-providers/{provider_key}` | `read` | `{provider,manifest}`. |
| PATCH | `/v1/channels/custom-providers/{provider_key}` | `admin` | Update definition; disabling emits `custom_provider.updated` + `custom_provider.disabled`. |
| DELETE | `/v1/channels/custom-providers/{provider_key}` | `admin` | Delete; referenced providers return `409 custom_provider_in_use`. |
| GET/POST | `/v1/channels/custom-providers/{provider_key}/validate` | `read`/`admin` | Validate the stored provider definition. |
| GET | `/v1/channels/oauth/{provider_key}/start?channel=...` | `admin` | Starts OAuth only when the manifest supports OAuth and app credentials are server-configured; otherwise `422 provider_unsupported_capability` or `oauth_not_configured`. |
| GET | `/v1/channels/oauth/callback` | public (signed state) | Verifies short-lived signed state, exchanges tokens, encrypts/persists connection, redirects to `/channels/{channel}/setup` with safe `oauth=error&code=...` codes; never touches the marketing `/integrations/oauth/callback` flow. |
| POST | `/webhooks/providers/{provider_key}/{connection_id}` | public (provider signature) | Per-connection callback route (1 MiB cap). Verifies signature through the provider adapter with decrypted connection credentials before parsing or DB writes, then applies events idempotently via the callback service. `200 {received,applied,duplicate,events}`; `2xx` only after durable insert; `503 storage_unavailable` on storage/registry failure. |

### 20.2 Send, template and read additions

- `POST /v1/messages/send` accepts mutually exclusive optional
  `connection_id` (pin; `allow_fallback=false`) or `provider_key` (restrict
  fallback candidates to that provider; `allow_fallback=true`). Explicit null
  selectors suppress a template's default `connection_id`. Direct-send channels
  are `email|sms|push|in_app`; webhook returns `422 invalid_channel`. Safe
  validation errors include `connection_not_found`,
  `connection_channel_mismatch`, `connection_unhealthy`, `invalid_provider`,
  `provider_unsupported_capability`, `channel_not_configured` and
  `no_healthy_provider`.
- Template create/update accepts direct-send channels only and a nullable
  validated `connection_id`; preview returns `title/body/connection_id` without
  sending.
- Ledger JSON adds `connection_id` and `allow_fallback`. `/v1/messages`, `/sends`
  and `/delivery-logs` accept canonical channels plus optional
  `provider`/`connection_id`; the read-only `in_app_webhook` alias expands to
  `in_app` + `webhook`.
- `/console/nav` exposes `provider_channels_total=4`, configured/verified/
  connected/unverified counts and per-channel status/default provider/logo
  metadata; Marketplace channel cards expose sanitized manifests and truthful
  statuses.

### 20.3 Errors, secrets and logo metadata

- Errors use Problem Details with stable codes including `invalid_channel`,
  `invalid_provider`, `invalid_payload` (field errors `invalid_public_config`,
  `invalid_credentials`, `invalid_id`, `duplicate_connection`, `unknown_field`),
  `invalid_auth_type`, `secret_field_missing`, `invalid_endpoint_url`,
  `ssrf_blocked`, `connection_not_found`, `connection_channel_mismatch`,
  `connection_unhealthy`, `connection_read_only`,
  `provider_unsupported_capability`, `oauth_not_configured`,
  `oauth_state_invalid`, `oauth_exchange_failed`, `custom_provider_exists`,
  `custom_provider_not_found`, `custom_provider_in_use`, `payload_too_large`,
  `provider_auth_failed`, `provider_unavailable`, `provider_rate_limited`,
  `provider_config_invalid`, `provider_rejected`, `provider_ambiguous`,
  `callback_signature_invalid`, `callback_provider_mismatch`,
  `invalid_callback_payload`, `callback_apply_failed` and
  `storage_unavailable`. Secret values never appear in responses, errors,
  audit rows, logs or fixtures; credentials are encrypted at rest and only
  decrypted inside adapters/engine.
- Manifest `logo` is local metadata: `logo.key` selects the bundled frontend
  asset (`resources/js/assets/providers/manifest.json`) and `logo.src`
  (`/provider-logos/{key}.svg`) is informational, not a served URL. The
  frontend resolves assets by key (no hotlinks) and renders a monogram/text
  fallback for keys without an approved asset (`apns` per Apple trademark
  restrictions, custom providers and unknown keys).

## 21. Authenticated analytics report (2026-12-31)

### 21.1 `GET /v1/analytics/event-volume`

Requires scope `read` (missing credentials `401 missing_credentials`, unknown
key `401 invalid_api_key`, missing scope `403 insufficient_scope`). Query:

| Parameter | Rule |
|---|---|
| `hours` | Optional strict decimal integer in `1..=720`; absent defaults to `24`. Any other value (`0`, `721`, negative, decimal, non-numeric, empty) returns `422 invalid_payload` with `errors[0].field = "hours"`. |

The report covers the dense UTC hourly windows `[start, end)` where `end` is
the current UTC hour boundary (`floor(epoch/3600)*3600`, epoch seconds) and
`start = end - hours*3600`. Buckets are ordered ascending with no holes:
`buckets[i].bucket = start + i*3600` for `0 <= i < hours`.

```json
{
  "start": 1798675200,
  "end": 1798682400,
  "hours": 2,
  "buckets": [
    {"bucket": 1798675200, "http": 2, "batch": 0, "sdk": 0, "imported": 1},
    {"bucket": 1798678800, "http": 0, "batch": 1, "sdk": 1, "imported": 0}
  ]
}
```

- Counts read the PostgreSQL-maintained `analytics.event_volume_hourly` rollup
  (bounded concurrency 2, 3 s statement and request timeout). Busy or
  unavailable PostgreSQL returns `503 service_unavailable`.
- Source totals use `events.events.occurred_at` hour and `source` mapping
  `http`, `batch`, `sdk`, `import` → `imported`; the current UTC hour is never
  included. Statement-level triggers on `events.events` update the rollup in
  the writing transaction, including backdated, updated and deleted events.
  Retention removes a dropped UTC day's rollup rows in the same transaction
  as its partition drop.

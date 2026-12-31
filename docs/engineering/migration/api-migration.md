# API migration

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Repository state: HEAD `4606307`.
Tasks: `ING-004` (receipt compatibility), `PROD-001` (adapter layer + contract tests),
`SDK-001` (conformance vectors), `PROD-003` (parity gate); decisions ADR-005, ADR-016,
ADR-022; owner question `OQ-14` (compatibility window).

This document defines how `/v1` HTTP behavior is preserved while backend internals are
replaced. **`/v1` is the public contract and stays unchanged**: same paths, methods, auth/
scopes, status codes, envelopes, error codes, headers, pagination/cursors, idempotency
behavior and SDK wire protocol. No API version bump and no new product feature is part of
migration; the dashboard and SDKs must run unmodified through compatibility adapters.

## 1. Verified current API surface (HEAD `4606307`)

- `apps/openengage/src/routes/api.rs` wraps 12 handler modules in the `IdempotencyKey`
  middleware group; all routes are registered through
  `ApplicationBuilder.api(...).api_prefix("/v1")` in `apps/openengage/src/app.rs`.
  Middleware `IdempotencyKey` currently no-ops for ingest paths, `/v1/imports*` and
  non-mutating methods (verified comment/implementation), and must remain behaviorally
  unchanged.
- Handler modules: `ingest`, `profiles`, `segments`, `journeys`, `delivery`, `privacy`,
  `imports`, `admin`, `workflows`, `connectors`, `channels`, `analytics`.
- Wire contracts live in `crates/contracts`: `src/lib.rs`, `openapi.json`, `limits.json`,
  `fixtures/wire.json`, `fixtures/event-catalog.json`, plus `tests/wire.rs`.
- Batch receipts: `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch` opts into the
  per-item `results[]` v2 receipt; without the header the existing v1 receipt is unchanged.
  A negotiated-v2 batch-only rejection code exists for replayed `messageId` conflicts.
- Problem details: RFC 9457 body with `application/problem+json`, `type` set to
  `https://docs.openengage.dev/problems/{code}` and the legacy `code` field; exact codes
  are preserved (`crates/contracts/src/lib.rs`).
- `bench/sdk-pipeline` exercises the real binary over HTTP with fresh DBs (ingest
  single/batch, receipt v2 + v1 fallback, dedupe replay after dropped ACK, schema
  rejection/quarantine, consent→delivery gate with fake provider, opt-in live web SDK);
  `.github/workflows/quality.yml` runs the `--ignored` pipeline tests.
- Console/Inertia page routes are registered separately (`routes/web.rs`,
  `handlers/dashboard.rs`); their props/view contract is covered in
  [`dashboard-migration.md`](dashboard-migration.md), while `/v1/console/*` account/session/
  MFA/admin JSON endpoints are part of this API surface.

## 2. Endpoint inventory (adapter coverage contract)

`PROD-001` requires an automated coverage test that enumerates every route registered in
`routes/api.rs` and fails if an endpoint group lacks an adapter, fixture and parity test.
Representative inventory (exact routes are the source of truth at implementation time):

| Group | Representative `/v1` endpoints (verified patterns) | New backend owner | Parity focus |
| --- | --- | --- | --- |
| Ingest | `POST /identify`, `/track`, `/page`, `/screen`, `/group`, `/alias`, `/batch` | `ING-001`..`ING-004`, `STO-001` | Status codes (202/200), v1/v2 receipt, dedupe replay, schema rejection/quarantine, idempotency |
| Profiles / identity | `GET /profiles`, `/profiles/{user_id}`, `/profiles/{user_id}/events`, `/consents`, `/export/{export_id}`; `POST /profiles/merge`, `/profiles/merges/{merge_id}/unmerge`, `/{user_id}/consents`, `/suppress`, `/tags`, `/export`; `DELETE /profiles/{user_id}` | `ID-001`, `STO-004`, `SRCH-004`, `LIFE-003`, export writer | Merge/unmerge/timeline history, consent/suppression, erasure, filters/pagination, export streaming |
| Segments | `GET/POST /segments`, `GET/PATCH/DELETE /segments/{segment_id}`, `/members`; `POST /segments/preview`, `/segments/{id}/preview`, `/preview`, `/reconcile`, `/snapshot`, `/export`, `GET /segments/{id}/export/{export_id}` | `SEG-001`..`SEG-006` | Rule AST/versioning, preview/count semantics, freshness/status fields, snapshot/CSV parity |
| Journeys | `GET/POST /journeys`, `GET /journeys/{journey_id}`, `/runs`, `GET /journey-runs/{run_id}`; `POST /journeys/{journey_id}/activate`, `/pause`, `/trigger`, `/validate`, `/journey-runs/{run_id}/cancel` | `WF-001/002`, `DUR-004` | Definition/revision JSON, graph vocabulary, run states, triggers/waits/re-entry |
| Delivery / templates / destinations | `GET/POST /templates`, `GET /templates/{id}`, `POST /templates/{id}/preview`; `POST /messages/send`, `GET /messages`; `GET/POST /destinations`, `PATCH/DELETE /destinations/{id}`; `POST /webhooks/providers/ses`, `/twilio`, `GET /unsubscribe/{token}` | `INT-001/002/004`, `DUR-005`, `WF-002` | Send receipt/state, consent gate, templates/preview, callback verification, destination CRUD, unsubscribe |
| Privacy / erasure | `POST /privacy/erasure`, `GET /privacy/erasure`, `/privacy/erasure/{request_id}`, `POST /privacy/retention/purge`, `POST /profiles/{user_id}/export`, `GET /exports/{export_id}` | `LIFE-002/003` | Erasure request lifecycle/steps, completion reports, export availability, consent/audit |
| Imports | `GET/POST /imports` (plus `/presets`, `/preview`, `/{import_id}`, `/errors`, `/errors/export`, `/report`, `/cancel`, `/pause`, `/resume`) | `DUR-005` (lease fencing) | Presets, dry-run diff, row error format, pause/resume/cancel, resumability |
| Admin / usage / limits / console JSON | `GET /audit-log`, `/usage`, `/limits`; `POST /console/login`, `/logout`, `/invitations`, `/role-permissions/{role}`, `/identity-providers`, `/mfa/*`, `/api-keys*`, `/users*`, `/audit/verify`, `PUT /console/limits`; `GET /console/session`, `/nav`, `/settings*` | `ANA-004` (usage/limits), unchanged auth/SSO/audit storage paths with adapter | Authz/scopes (INV-I2), one-time secrets, audit chain verify, no stale usage/limits, permission states |
| Workflows / devices / in-app | `POST /devices`, `/devices/unregister`, `DELETE /devices/{device_id}`; `GET /in-app/messages`, `POST /in-app/messages/{message_id}/read`; `GET /engagement/summary`, `POST /engagement` | `INT-002`, `WF-002`, `DUR-005` | Device registration, in-app state, channel engagement counters |
| Connectors | `GET /connectors/catalog`, `/connections`, `POST /connections`, `GET /connectors/oauth/{provider}/start`, `GET/POST /connectors/flows`, `GET/PATCH/DELETE /connectors/flows/{flow_id}`, `/test`, `/sync`, `GET /connectors/deliveries`, `/{delivery_id}`, `POST /deliveries/replay-batch` | `INT-001/003/004` | Catalogue, OAuth state/CSRF, flow validation/run ledger, replay/DLQ disposition |
| Channels | `GET /channels`, `GET/POST /channels/custom-providers`, `GET /channels/oauth/{provider_key}/start`, `/oauth/callback`, `GET /channels/{channel}/providers`, `/connections`, `POST /connections`, `GET/PUT /channels/{channel}/route`, `POST /webhooks/providers/{provider_key}/{connection_id}` | `INT-002/003` | Provider catalogue/manifests, connection secrets handling, route rules, callback verification |
| Analytics | `GET /analytics/event-volume` | `ANA-002/003/004` | Projection-backed rollups vs legacy rollup, freshness/availability states, envelope/rounding tolerances |

Non-`/v1` surface: `/up`, `/readyz` (readiness contract; schema version check added by
`MIG-002`), plain routes and Inertia web pages (`/`, `/console/*`, `/invite/accept`) —
status/envelope behavior preserved, web pages covered by `dashboard-migration.md`.

## 3. Compatibility adapter layer (`PROD-001`)

- **Shape**: one adapter per endpoint group/capability implementing a common
  `ApiAdapter { capability(), handle(req, ctx) -> Result<AdapterResponse, ProblemDetails> }`
  contract; backend mode resolved from `CapabilityFlags` (`Legacy`, `New`, `Shadow`) per
  capability, with fail-safe default `Legacy`. Adapters translate request → new service →
  legacy response envelope (or new service already returns the envelope); they contain no
  business rules or SQL (boundaries from `CORE-004`).
- **No duplicate mutation in shadow**: `Shadow` runs the new path only for read-only
  requests (or an isolated dry-run comparison) and logs bounded divergence without PII;
  mutations are never executed twice. Ingest shadow is limited to validation/normalization
  comparison, not storage writes.
- **Single backend per request**: a request never mixes legacy read + new write (or vice
  versa) unless the shared storage contract guarantees it (hybrid reader `STO-004`).
- **Fidelity**: exact status codes, JSON field names/types/nullability (including fields
  the dashboard ignores), `application/problem+json` content type, `code`/`type`/`title`/
  `detail`/`errors` fields, headers (`Retry-After`, receipt header, idempotency behavior,
  content types), pagination/cursor shapes, and auth scope/role checks (`INV-I2`,
  `INV-I4`) are preserved. Unknown/new backend failures map to explicit documented 5xx/
  availability problem-details — never to `200`, empty lists or zero (INV-R4).
- **Idempotency**: `IdempotencyKey` middleware semantics are unchanged; new backend
  idempotency (`ING-002`/`INT-004`/durable task keys) must not weaken or bypass existing
  replay protection for `/v1/imports*`, admin mutations and send/delivery endpoints.
- **Auth/SSO/audit**: OIDC/WebAuthn/TOTP/MFA, API key hashing/rotation/revocation, role/
  permission matrix and hash-chained audit verification are preserved; adapters may only
  delegate to refactored storage (`ID-001` etc.) with the same enforcement order.

## 4. Receipt v2 / v1 fallback (`ING-004`)

- The wire contract is frozen:
  - No `X-OpenEngage-Receipt-Version` header (or explicit v1 negotiation) → the **v1
    batch receipt is unchanged** (existing SDKs keep working).
  - `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch` → per-item `results[]` v2
    receipt, including the documented negotiated-v2 replay-conflict rejection behavior.
  - The header is honored only where it is valid today (batch endpoint); unknown/unsupported
    values follow the current documented negotiation error behavior, not a silent fallback
    that hides client bugs — preserve exact current behavior.
- New ingestion (`ING-001`/`ING-002` with block/log storage) must pass the full receipt
  conformance suite before cutover: single/batch, duplicate replay after dropped ACK,
  dedupe content-hash behavior, strict/permissive schema rejection + quarantine,
  admission/limit problem-details, chunking (request max 2,500 records, `CHUNK_SIZE=250`)
  and atomic/partial failure semantics exactly as today.
- `SDK-001` publishes/proves conformance vectors; SDKs are **not** changed except optional
  backward-compatible batching later; `sdks/web-js`, `sdks/ios`, `sdks/android`,
  `sdks/server-rust` continue against the same wire contract (F15). v1 support remains for
  the whole compatibility window (`OQ-14`).

## 5. Problem details, errors and availability states

- Canonical shape: RFC 9457 `application/problem+json` with `type =
  https://docs.openengage.dev/problems/{code}` plus `code`, `title`, `detail`, optional
  `errors[]`/fields, and status matching the HTTP response. This is **Verified** in
  `crates/contracts/src/lib.rs` tests.
- Adapters carry an explicit mapping table from new backend errors to preserved legacy
  codes; unmapped errors become a documented 5xx availability problem-detail (honest
  failure), never a generic success/empty result. Dashboard explicitly renders error
  states (INV-R4; `dashboard-migration.md`).
- Retry semantics: `Retry-After`, `503`/`429` behavior, idempotency replay responses and
  validation error lists are frozen in fixtures. Rate-limit/admission codes from `ING-003`
  must match existing limits responses and `GET /v1/limits` (`crates/contracts/limits.json`).
- Availability of new subsystems (e.g. analytics engine/compaction) must be surfaced
  explicitly in endpoints whose results depend on freshness (e.g. rollups, segment preview/
  membership, usage); contract tests cover degraded/unavailable fixtures.

## 6. Contract tests and fixtures

| Layer | Test / artifact | Gate |
| --- | --- | --- |
| Wire fixtures | Extend `crates/contracts/fixtures/wire.json` (+ new per-group fixtures under `crates/contracts/fixtures/`) with request/response pairs and problem-details for every endpoint group | `crates/contracts/tests/wire.rs` + `scripts/check-quality.sh required` |
| Route coverage | Test enumerates `routes/api.rs` registrations and asserts every route has adapter + fixture | `PROD-001` acceptance; fails CI on uncovered route |
| Golden parity | For frozen fixtures, legacy vs new (`Shadow`) responses compared field-by-field; documented tolerance list (e.g. explicitly allowed ordering/rounding) reviewed and checked into test source | Zero unexplained diffs before `PROD-003` |
| Ingest/SDK | `bench/sdk-pipeline` + ignored live Node web SDK test; `SDK-001` conformance vectors across SDKs | Existing CI `--ignored` job + new vectors |
| Authz/security | Scope/role matrix tests (`SEC-001`), OIDC/WebAuthn/MFA, API key rotation/revocation, audit verify | `SEC-001` gate |
| Dashboard | `PROD-002` page fixtures/smoke + server `dashboard_parity`/`dashboard_reads`/`overview_usage_http` tests | `PROD-002` before `PROD-003` |
| Operator | Upgrade on populated DB (`PROD-003`), rollback drill (`rollback-strategy.md`) | Removal gate |

Contract tests use disposable DBs (`TestDb`) and never call real providers (fake provider
patterns as in `bench/sdk-pipeline`/`INT-004`); live provider validation is separate and
explicitly opt-in. Fixtures contain no PII/secrets.

## 7. Deprecation and compatibility window

- `/v1` remains the only public version; no `/v2` is introduced. Receipt v2 is negotiated
  by header, not by URL.
- `OQ-14` sets the compatibility window for legacy adapters and SDK v1 fallback. Default
  recommendation: keep legacy adapter paths and v1 receipt support until at least one
  release after `PROD-003` and after telemetry (`OBS-001`) shows zero legacy-mode traffic/
  client usage for the window; removal requires owner sign-off.
- Deprecation is **not** done by removing endpoints: first mark internally, publish upgrade
  notes if any behavior changes (none expected), monitor usage/divergence metrics per
  capability. No deprecation of `/v1` paths or problem-details codes is planned.
- Legacy route/handler removal is per endpoint group only after (`FEATURE_PARITY_MATRIX.md`):
  parity tests pass, shadow agreement, rollback exercised, and no legacy traffic/consumers
  (dashboard and SDKs verified). Removal is tracked in `LEG-001`..`LEG-004`/`PROD-003`; no
  route is deleted just because a new service exists.

## 8. Rollback

- **Per-capability flag flip** (`New` → `Legacy`) is the primary rollback while legacy
  handlers/storage remain; it is per request-consistent and takes effect without redeploy
  (audited flag change). In-flight idempotency keys and request retries keep their semantics.
- **Shadow** can be disabled independently; it never mutates.
- **After legacy removal** rollback requires the rollback strategy for storage/state
  ([`rollback-strategy.md`](rollback-strategy.md)); no flag flip can restore deleted
  handlers — this is a point of no return per endpoint group.
- Rollback triggers and drills: rising 5xx/parity divergence, authz regression, idempotency/
  receipt mismatch, SDK pipeline failure, contractual error-shape drift. Adapter layer must
  be deployable with both paths compiled for the whole compatibility window.

## 9. Task mapping and acceptance

- `ING-004`: receipt v2/v1 adapter + conformance vectors; `bench/sdk-pipeline` passes;
  ingest parity accepted.
- `SDK-001`: protocol conformance vectors; SDK tests unchanged/passing.
- `PROD-001`: all endpoint groups have adapter, coverage test, frozen fixtures,
  problem-details/status code parity, per-capability flags/modes, Inertia props preserved.
- `PROD-003`: all F15/F16 acceptance and dashboard parity across the matrix; operator
  upgrade validated.
- Removal of legacy handlers only under `LEG-*` gates.

## 10. Non-goals and risks

- No new `/v2` API, no endpoint redesign, no field cleanup/renames, no change to SDK wire
  protocol, no dashboard redesign.
- **R-11** (dashboard breakage from response drift) is mitigated by adapters/fixtures/
  coverage tests; **R-10** (migration divergence) by single backend per request + flags;
  **R-22** (provider/security regressions) by adapter contract tests and `SEC-001`.
  These stay open until `PROD-001`..`PROD-003`/`SEC-001` evidence exists.

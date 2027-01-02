# API migration

Status: **Historical migration blueprint; compatibility premise superseded**. Updated: 2027-01-02.
Tasks: `ING-004` (receipt compatibility), `PROD-001` (adapter layer + contract tests),
`SDK-001` (conformance vectors), `PROD-003` (parity gate); decisions ADR-005, ADR-016,
ADR-022; OQ-14 resolved by the pre-release product context.

This document records an earlier migration plan that assumed an API compatibility window.
That premise is superseded: this is a first public release with no external users, and the
dashboard, SDKs, API, schema and formats can change together. Production API definitions
live in `crates/contracts/openapi.json` and runtime validation remains active. Historical
test and benchmark descriptions below are not instructions; the root `AGENTS.md` defines
the current unit-only testing policy.

OpenAPI is the production API specification. Automated route-parity fixtures and contract
tests were removed; no test coverage claim is made for method/path synchronization.

Current send contract: direct email/SMS sends require a configured eligible channel route.
Without one, `POST /v1/messages/send` returns `422 channel_not_configured` before it writes
a ledger/job. The built-in in-app route remains connectionless. See the pass-12 evidence in
`PRE_RELEASE_REFACTOR_CHECKLIST.md`.

## 1. Verified current API surface

- `apps/openengage/src/routes/api.rs` wraps 13 handler modules in the `Idempotency-Key`
  middleware group; all routes are registered through
  `ApplicationBuilder.api(...).api_prefix("/v1")` in `apps/openengage/src/app.rs`.
  The middleware no-ops for ingest paths, `/v1/imports*` and non-mutating methods.
  PostgreSQL claims serialize matching keys across app processes; query strings and bodies
  participate in replay identity. In-flight rows return 409 and expire after five minutes.
  If an API process stops after a handler commits but before the replay row is completed,
  a same-key retry after that lease can execute the handler again; this boundary is not
  transactional exactly-once. Completed replays retain status/body for 24 hours, set
  `Idempotent-Replayed`, and omit original response headers; one-time `signing_secret`
  fields are redacted from destination mutation replays.
- Handler modules: `ingest`, `profiles`, `segments`, `journeys`, `delivery`, `privacy`,
  `imports`, `admin`, `workflows`, `connectors`, `channels`, `analytics`, `search`.
- The production API contract lives in `crates/contracts`: `src/lib.rs`, `openapi.json`,
  `limits.json`, and the event catalog. Runtime request validation remains in the
  application and contract crate.
- Batch receipts: `X-OpenEngage-Receipt-Version: 2` on `POST /v1/batch` opts into the
  per-item `results[]` v2 receipt; without the header the existing v1 receipt is unchanged.
  A negotiated-v2 batch-only rejection code exists for replayed `messageId` conflicts.
- Problem details: RFC 9457 body with `application/problem+json`, `type` set to
  `https://docs.openengage.dev/problems/{code}` and the legacy `code` field; exact codes
  are preserved (`crates/contracts/src/lib.rs`).
- Console/Inertia page routes are registered separately (`routes/web.rs`,
  `handlers/dashboard.rs`); their props/view contract is covered in
  [`dashboard-migration.md`](dashboard-migration.md), while `/v1/console/*` account/session/
  MFA/admin JSON endpoints are part of this API surface.

## 2. Historical endpoint inventory

The following routes were recorded as representative paths during migration. The current
registered routes and production request/response behavior are defined by the application
and `crates/contracts/openapi.json`; this table is historical and is not a route-coverage
gate.

| Group | Representative `/v1` endpoints (verified patterns) | New backend owner | Parity focus |
| --- | --- | --- | --- |
| Ingest | `POST /identify`, `/track`, `/page`, `/screen`, `/group`, `/alias`, `/batch` | `ING-001`..`ING-004`, `STO-001` | Status codes (202/200), v1/v2 receipt, dedupe replay, schema rejection/quarantine, idempotency |
| Profiles / identity | `GET /profiles`, `/profiles/{user_id}`, `/profiles/{user_id}/events`, `/consents`, `/export/{export_id}`; `POST /profiles/merge`, `/profiles/merges/{merge_id}/unmerge`, `/{user_id}/consents`, `/suppress`, `/tags`, `/export`; `DELETE /profiles/{user_id}` | `ID-001`, `STO-004`, `SRCH-004`, `LIFE-003`, export writer | Merge/unmerge/timeline history, consent/suppression, erasure, filters/pagination, export streaming |
| Segments | `GET/POST /segments`, `GET/PATCH/DELETE /segments/{segment_id}`, `/members`; `POST /segments/preview`, `/segments/{id}/preview`, `/preview`, `/reconcile`, `/snapshot`, `/export`, `GET /segments/{id}/export/{export_id}` | `SEG-001`..`SEG-006` | Rule AST/versioning, preview/count semantics, freshness/status fields, snapshot/CSV parity |
| Journeys | `GET/POST /journeys`, `GET /journeys/{journey_id}`, `/runs`, `GET /journey-runs/{run_id}`; `POST /journeys/{journey_id}/activate`, `/pause`, `/trigger`, `/validate`, `/journey-runs/{run_id}/cancel` | `WF-002`, `DUR-001`, `DUR-004` | Definition/revision JSON, graph vocabulary, run states, triggers/waits/re-entry |
| Delivery / templates / destinations | `GET/POST /templates`, `GET /templates/{id}`, `POST /templates/{id}/preview`; `POST /messages/send`, `GET /messages`; `GET/POST /destinations`, `PATCH/DELETE /destinations/{id}`; `POST /delivery-logs/discard`; `POST /webhooks/providers/ses`, `/twilio`, `GET /unsubscribe/{token}` | `INT-001/002/004`, `DUR-005`, `WF-002` | Send receipt/state, consent gate, templates/preview, destination CRUD, operator disposition, callbacks and unsubscribe |
| Privacy / erasure | `POST /privacy/erasure`, `GET /privacy/erasure`, `/privacy/erasure/{request_id}`, `POST /privacy/retention/purge`, `POST /profiles/{user_id}/export`, `GET /exports/{export_id}` | `LIFE-002/003` | Erasure request lifecycle/steps, completion reports, export availability, consent/audit |
| Imports | `GET/POST /imports` (plus `/presets`, `/preview`, `/{import_id}`, `/errors`, `/errors/export`, `/report`, `/cancel`, `/pause`, `/resume`) | `DUR-005` (lease fencing) | Presets, dry-run diff, row error format, pause/resume/cancel, resumability |
| Admin / usage / limits / console JSON | `GET /audit-log`, `/usage`, `/limits`; `POST /console/login`, `/logout`, `/invitations`, `/role-permissions/{role}`, `/identity-providers`, `/mfa/*`, `/api-keys*`, `/users*`, `/audit/verify`, `PUT /console/limits`; `GET /console/session`, `/nav`, `/settings*` | `ANA-004` (usage/limits), unchanged auth/SSO/audit storage paths with adapter | Authz/scopes (INV-I2), one-time secrets, audit chain verify, no stale usage/limits, permission states |
| Devices / in-app engagement | `POST /devices`, `/devices/unregister`, `DELETE /devices/{device_id}`; `GET /in-app/messages`, `POST /in-app/messages/{message_id}/read`; `GET /engagement/summary`, `POST /engagement` | `INT-002`, `DUR-005` | Device registration, in-app state, channel engagement counters |
| Connectors | `GET /connectors/catalog`; `GET/POST /connections`, `GET/PATCH/DELETE /connections/{connection_id}`, `POST /connections/{connection_id}/test`; `GET /connectors/oauth/{provider}/start`; `GET/POST /connectors/flows`, `GET/PATCH/DELETE /connectors/flows/{flow_id}`, `POST /flows/{flow_id}/test`, `/sync`; `GET /connectors/deliveries`, `GET /deliveries/{delivery_id}`, `POST /deliveries/{delivery_id}/replay`, `/deliveries/replay-batch` | `INT-001/003/004` | Catalogue, OAuth, connection secrets, flow validation/run ledger, replay and DLQ disposition |
| Channels | `GET /channels`, `GET/POST /channels/custom-providers`, `GET /channels/oauth/{provider_key}/start`, `/oauth/callback`, `GET /channels/{channel}/providers`, `/connections`, `POST /connections`, `GET/PUT /channels/{channel}/route`, `POST /webhooks/providers/{provider_key}/{connection_id}` | `INT-002/003` | Provider catalogue/manifests, connection secrets handling, route rules, callback verification |
| Analytics | `GET /analytics/event-volume` | `ANA-002/003/004` | Projection-backed rollups vs legacy rollup, freshness/availability states, envelope/rounding tolerances |

Non-`/v1` surface: `/up`, `/readyz` (readiness contract; schema version check added by
`MIG-002`), plain routes and Inertia web pages (`/`, `/console/*`, `/invite/accept`) —
status/envelope behavior preserved, web pages covered by `dashboard-migration.md`.

## 3. Compatibility adapter layer (`PROD-001`, removed pre-release)

> Pre-release cleanup note: the capability flag layer was never wired into
> handlers and has been removed (see `PRE_RELEASE_REFACTOR_CHECKLIST.md`). The
> historical design below records the original migration contract; the
> canonical handlers are now the sole runtime path.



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
- **Idempotency**: PostgreSQL reservations serialize active admin mutations across API
  processes; request identity includes the raw query and body. Replays preserve stored
  status/body, omit original response headers, and redact one-time destination signing
  secrets. The five-minute in-flight lease can permit a repeat after owner loss between a
  handler commit and replay completion. Imports and ingest keep their domain-owned paths.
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
  validation error lists remain production API behavior. Rate-limit/admission codes from
  `ING-003` are described by `GET /v1/limits` (`crates/contracts/limits.json`).
- Availability of new subsystems (e.g. analytics engine/compaction) must be surfaced
  explicitly in endpoints whose results depend on freshness (e.g. rollups, segment preview/
  membership, usage).

## 6. Production API specifications and runtime validation

The machine-readable API contract remains in `crates/contracts/openapi.json`,
`crates/contracts/limits.json`, and the event catalog. The application and contract crate
continue to validate requests, scopes, identifiers, payload sizes, and documented error
shapes at runtime. Dashboard and SDK callers must be updated with those production
contracts when an API changes. Historical contract fixtures and contract-test gates were
removed by the repository's unit-only testing policy; they are not release requirements.

## 7. Historical deprecation and compatibility proposal (superseded)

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

## 8. Historical rollback proposal (superseded; see `rollback-strategy.md`)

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

- `ING-004`: receipt adapter and runtime behavior remain part of the ingestion API.
- `SDK-001`: SDK protocol behavior is documented in production specifications.
- `PROD-001`: endpoint groups retain explicit request validation, problem-details/status
  behavior, per-capability modes, and Inertia props.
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

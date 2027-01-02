# Dashboard migration

> Pre-release note (2027-01-01): SEG-002 columnar runtime evaluation and SEG-003
> bitmap were removed from runtime as dead/experiment-only paths; planned SQL
> evaluation is canonical and dashboard contracts are unchanged.


Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Repository state: HEAD `4606307`.
Tasks: `PROD-002` (dashboard verification, M11), supported by `PROD-001`, `ANA-004`,
`SEG-006`, `WF-002`, `INT-*`, `SRCH-004`, `ID-001`, `LIFE-003`; final gate `PROD-003`;
decision ADR-022, ADR-016; risk R-11.

This document defines how the dashboard keeps working **unchanged** while backend
internals are replaced. Migration is a **contract preservation exercise**, not a redesign:
Inertia/React pages, styles, navigation, components and user flows stay as they are. Only
contract-only changes explicitly listed and reviewed under `PROD-002` are allowed (expected:
none or minimal). No dashboard code was modified while writing this blueprint.

## 1. Verified current dashboard shape (HEAD `4606307`)

- **Pages** (`apps/openengage/resources/js/pages/Dashboard/`): `Overview`, `Profiles`,
  `ProfileDetail`, `Segments`, `SegmentBuilder`, `SegmentDetail`, `Journeys`,
  `JourneyDetail`, `Sends`, `DeliveryLogs`, `Destinations`, `Channels`, `ChannelSetup`,
  `Integrations`, `ConnectorSetup`, `ConnectorRuns`, `Imports`, `ImportDetail`, `Privacy`,
  `Usage`, `Audit` (plus `Login`, `InviteAccept`, shared `Error`). Unit tests sit beside
  pages (e.g. `DeliveryLogs.test.ts`, `Sends.test.ts`).
- **Client libraries** (`resources/js/lib/`): `api.ts` (fetch + problem-details handling/
  toast suppression), `types.ts` (source of client prop/JSON types), `segmentRule/`
  (rule model/sections/composer), `journeyGraph.ts` (pure layout: nodes/edges → levels/
  paths), `channels.ts`, `providerAssets.ts`, `providerBrand.ts`, `connectors.ts`,
  `integrations.ts`, `deliveryFeedback.ts`, `templates.ts`, `segmentLifecycle.ts`,
  `usageTabs.ts`, `navigation.ts`, `consoleAdmin.ts`, plus `components/*` (`channels`,
  `segments`, `journeys`, `delivery`, `overview`, `profiles`, `ui`, etc.).
- **Server page routes** (`routes/web.rs` → `handlers/dashboard.rs`): root aliases
  (`/`, `/profiles`, `/segments`, `/journeys`, `/sends`, `/delivery-logs`, `/destinations`,
  `/channels`, `/integrations`, `/privacy`, `/imports`, `/usage`, `/audit`) and canonical
  `/console/overview`, `/console/profiles/...`, `/console/segments/...`, etc., rendered as
  Inertia pages with props from `http/handlers/dashboard*`, `console/` controllers and
  session middleware.
- **JSON API used by pages**: `/v1/*` endpoint groups in
  [`api-migration.md`](api-migration.md) (`/v1/profiles`, `/v1/segments`, `/v1/journeys`,
  `/v1/templates`, `/v1/messages`, `/v1/destinations`, `/v1/channels`, `/v1/connectors`,
  `/v1/imports`, `/v1/privacy`, `/v1/usage`, `/v1/limits`, `/v1/audit-log`,
  `/v1/analytics/event-volume`, `/v1/console/*` admin/session/MFA endpoints, etc.).
- **Existing tests**: Vitest unit tests under `resources/js` (e.g. `lib/*.test.ts`,
  page tests), type check/build scripts; server-side Inertia/JSON tests
  `apps/openengage/tests/dashboard_parity.rs`, `dashboard_reads.rs`,
  `overview_usage_http.rs`; CI runs dashboard vitest, type check and build.
- **Invariants**: INV-R4 (backend errors surfaced explicitly; never empty-list/zero
  substitution), INV-I2 (permission/role states preserved), `/v1` problem-details shape
  (RFC 9457 + `code`).

## 2. Contract surfaces by page capability

Each row must keep props and JSON envelopes identical (field names, types, nesting,
nullability, status values, pagination shapes). Backend owners move behind adapters; the
page does not change.

| Capability (pages) | Contract surface to preserve | Backend owner / task |
| --- | --- | --- |
| Overview/diagnostics (`Overview`) | Inertia props + overview/usage/analytics JSON envelope, setup-guide derived from real state, unavailable/error states, freshness/rounding | `ANA-004`, `PROD-001` |
| Profiles/directory (`Profiles`, `ProfileDetail`) | List filters/pagination/search envelope, profile detail/timeline/events/consents/inspector props, merge/unmerge/suppress/tags/erasure actions, explicit not-found/error states | `ID-001`, `STO-004`, `SRCH-004`, `LIFE-003` |
| Segment builder (`Segments`, `SegmentBuilder`, `SegmentDetail`) | Rule AST JSON + `rule_version`, preview/count envelope, freshness/lifecycle fields, membership/snapshot/CSV export shapes, validation errors | `SEG-001`..`SEG-006` |
| Journeys (`Journeys`, `JourneyDetail`) | Definition/revision JSON, graph node/edge vocabulary, run/state history, validate/activate/pause/trigger/cancel envelopes, schedule/waits semantics | `WF-002`, `DUR-001`, `DUR-004` |
| Sends / delivery logs (`Sends`, `DeliveryLogs`) | Send/template/recipient/status fields, delivery feedback/retry/discard actions, callback states, explicit error states | `INT-001/002/004`, `DUR-005` |
| Templates / destinations | Template CRUD/preview JSON, destination CRUD/provider fields, masked secrets, test/validation errors | `INT-002` (template path kept behind storage API), `PROD-001` |
| Channels (`Channels`, `ChannelSetup`) | Channel summary/capability fields, provider manifest keys/assets, custom providers, connections (secret one-time display), route rules, OAuth start/callback redirect behavior | `INT-002/003` |
| Integrations (`Integrations`, `ConnectorSetup`, `ConnectorRuns`) | Connector catalog/provider manifests/keys/assets, OAuth flows, flow test/activate/sync envelopes, run/snapshot/reconciliation/delivery lists, replay/DLQ dispositions | `INT-003`, `INT-004` |
| Imports (`Imports`, `ImportDetail`) | Presets, mapping validation/dry-run diff, row error shapes, pause/resume/cancel, progress/status, error export/report downloads | `DUR-005` |
| Privacy (`Privacy`) | Erasure request/steps/completion report, retention purge, exports/DSAR download states, consent/suppression fields, remote action reporting | `LIFE-002/003` |
| Usage/limits (`Usage`) | Usage counters/tabs, limits registry/read/write envelopes, honest unavailable states (no stale aggregates) | `ANA-004`, `PROD-001` |
| Audit/governance (`Audit`) | Audit log/filter/pagination, chain verify result, roles/permissions/session/admin props, one-time secret displays | `ID-001`/unchanged storage via `PROD-001`; `SEC-001` |
| Auth/session/invite (`Login`, `InviteAccept`, console shell) | Cookie/session behavior, CSRF, OIDC/WebAuthn/TOTP/MFA redirects/errors, invitation preview/accept, nav/session props | `PROD-001`, `SEC-001` |

Any prop produced by Inertia controllers is as contractual as `/v1` JSON: both need frozen
fixtures and parity checks (`PROD-001`/`PROD-002`).

## 3. Rule AST contract (segment builder)

The segment rule builder (`lib/segmentRule/model.ts`, `sections.ts`, `useRuleComposer.ts`)
edits a **versioned rule JSON** stored in `segments.segment_defs.rule` (JSONB, up to 1 MB)
with `rule_version` and `snapshot_rule_version`; previews/counts come from the evaluator.
Migration must preserve:

- **AST shape and versioning**: all node types, nested boolean groups, operator/comparator
  names, property/event/trait fields, value types, rolling-window/relative-time units and
  anchors, negation/limits; `rule_version` semantics and snapshot snapshots unchanged.
  The canonical planned SQL evaluator (`SEG-001`) evaluates the same AST —
  it does not introduce a new rule language or normalize stored rules in a way that changes
  client-visible JSON.
- **Preview/count semantics**: sample preview payload (`SegmentPreview`), exact count vs
  preview semantics, freshness/SLO/exposure fields, validation error shape/location, empty
  segment behavior, limits enforcement. `BASE-002` differential oracle plus `SEG-006`
  shadow comparisons must agree on the frozen corpus (all rule node types, rolling windows,
  late events, merges); no UI change to hide divergence.
- **Lifecycle/membership fields**: `mode` (static/live), status, `rule_version`,
  `snapshot_rule_version`, membership status/counts/freshness, captured/snapshot metadata
  used by `segmentLifecycle.ts` and `SegmentDetail.tsx` remain populated with the same
  meaning.
- **Snapshots/static lists/CSV**: provenance after source deletion, identity moves, erasure
  consistency, export polling/download envelopes (`SEG-005` parity).
- **No client rewrite**: `types.ts` rule types and builder components remain valid; any
  new outcome (e.g. planner strategy) is internal and must not add required UI controls.

## 4. Journey graph vocabulary

Journey definitions use a node/edge JSON vocabulary stored in revisions and rendered by
`lib/journeyGraph.ts` (pure layout: levels derived from directed edges; node types such as
trigger → wait → branch → parallel actions → merged exit; node fields `id`, `type`, `name`,
`raw`, edge `from`/`to`/`label`) and `JourneyDetail.tsx` canvas.

Migration must preserve:

- **Definition/revision JSON**: node/edge types, ids, labels, branch conditions/weights,
  wait/timer/relative-time config, parallel/merge semantics, goals/exit/re-entry/frequency
  caps/quiet hours, version/revision metadata and validation errors. The current Journey
  runtime (`WF-002`) executes this vocabulary through `JourneyRuntimeAdapter`; it does not
  rename node types, change graph inputs or require a new canvas format.
- **Graph layout inputs**: the canvas receives the same `nodes`/`edges` props (including
  `raw` fields it inspects); unknown-extension handling and labels stay unchanged. If the
  runtime persists compiled/expanded internals, they are additive and not exposed as
  required client fields.
- **Run state vocabulary**: `journey_runs` states, waiters/timers visibility, run history
  list/detail envelopes, trigger/validate/activate/pause/cancel responses and status codes
  unchanged; durable execution (`DUR-004`) must not leak internal lease/outbox fields into
  required UI state.
- **Scenario parity**: event/segment/scheduled triggers, waits, splits, goals, re-entry,
  quiet hours/frequency caps, exit-while-waiting and crash/lease recovery tested against
  the same fixtures (`WF-002` + `DUR-004`).

## 5. Provider manifests and catalogue contracts

The channel/integration UI (`lib/channels.ts`, `connectors.ts`, `providerAssets.ts`,
`providerBrand.ts`, `integrations.ts`, `components/channels/*`, `assets/providers/README.md`)
depends on server-provided manifests and catalogue keys:

- **Channels**: `GET /v1/channels` summary, `GET /v1/channels/{channel}/providers` provider
  manifests, `GET/POST /v1/channels/custom-providers`, connections/route endpoints. Preserve
  channel keys, provider keys, capability fields, required/optional config fields, secret
  masking/one-time display, validation errors, OAuth start/callback redirects and status
  semantics. Provider assets/brand keys are looked up by key; keys must not be renamed.
- **Connectors/marketplace**: `GET /v1/connectors/catalog` (catalogue entries/keys/assets/
  auth types/actions), connections, OAuth start, flow CRUD/test/sync, deliveries/replay.
  `INT-003` moves execution onto the unified ledger/runtime but keeps the catalogue,
  manifests, OAuth state/CSRF behavior, snapshot/reconciliation fields and delivery/DLQ
  envelopes. Provider keys remain stable even if runtime internals change.
- **Templates/destinations**: template variables/preview envelope, destination/provider
  fields, masked secrets, test-send/delivery feedback semantics (`deliveryFeedback.ts`).
- **One-time secrets**: API keys, channel/connector/OAuth secrets remain returned only at
  creation/rotation as today; never added to list/detail props.
- **Manifest evolution**: new providers/fields may be additive and optional; existing
  manifest keys/types/semantics cannot change without a reviewed contract-only diff and
  versioning (prefer additive capability fields). Custom-provider form/validation behavior
  stays unchanged.

## 6. Props/JSON compatibility and UI states

- **Inertia props** (`HandleInertiaRequests`, page controllers) and **JSON envelopes**
  (`lib/api.ts`, `types.ts`) are frozen contract fixtures. `types.ts` stays the client
  source of truth; adapter/server changes must satisfy it (or a reviewed contract-only
  diff — §7).
- **States**: every page must preserve:
  - loading/skeleton and client-side pending states;
  - empty states (distinct from errors/unavailable);
  - explicit error states (problem-details message/inline errors/retry/toast behavior,
    `api.ts` semantics, INV-R4) — new backend failures must not render as zero/empty lists;
  - `unavailable`/degraded/`unknown` states for optional subsystems (search, analytics,
    integrations, delivery feedback) with the same status vocabulary and setup guidance;
  - permission/role states (hidden/disabled actions, `INV-I2`), session expiry/login
    redirects, unauthenticated/forbidden errors;
  - freshness/status indicators (segment freshness, usage age, queue/worker availability)
    derived honestly from replacement backend (no fake "healthy").
- **Pagination/filtering/sorting/cursors**: query parameters and response cursors/shapes
  unchanged; new storage/read paths (`STO-004`, `SRCH-004`) satisfy the same semantics.
- **Downloads/exports**: CSV/DSAR/error exports remain streaming/bounded-memory
  (`SEG-005`, `F2/F4/F14`) with the same content headers/availability flow; expiry/
  availability errors explicit.
- **No API-shape "improvements"**: renames, removals, unit changes (ms vs s), status enum
  changes or numeric format changes (precision/rounding beyond documented tolerance) are
  forbidden unless explicitly accepted in the contract-only diff list.

## 7. Contract-only diffs (expected none)

A contract-only diff is a change to the client-visible contract that does not alter UI
layout/behavior, is justified by a replacement backend limitation, and is reviewed and
documented in `PROD-002`. Examples that must be explicitly listed if they occur:
numerically equivalent rounding differences in overview/analytics aggregates (tolerance
recorded), omitted optional fields previously always null (prefer keeping them), additive
optional capability metadata. Not allowed as "contract-only": visual/UX changes, navigation
changes, new required fields, removed fields, changed status meanings, changed error
codes/shapes, or hiding errors. The default and expected outcome is **zero contract-only
diffs**; any diff requires owner/architecture review and a test asserting both sides.

## 8. Verification and tests (`PROD-002`)

1. **Existing tests**: run dashboard unit tests (`npm run test:unit` — Vitest), type check
   (`types:check`), and production build; all pass unchanged. Server tests
   (`dashboard_parity.rs`, `dashboard_reads.rs`, `overview_usage_http.rs`) pass against
   reconstructed APIs.
2. **Page fixture harness**: deterministic fixtures mirroring frozen `/v1` envelopes and
   Inertia props (legacy and new backend variants) for every Dashboard page and key
   component (rule builder, journey canvas, delivery logs, erasure dialog, channel/
   connector setup); assert semantic rendering and states rather than brittle DOM snapshots.
3. **Contract-diff guard**: schema/type/snapshot tests over props/JSON fixtures fail on
   unexpected envelope changes; the documented contract-only diff list (if any) is the only
   allowed exception. Fixture tests run with both `Legacy` and `New` adapter modes
   (`PROD-001` flags).
4. **State matrix**: loading, empty, error, unavailable/degraded, permission/role,
   unauthenticated/expired-session states exercised for representative pages; INV-R4 test
   asserts errors are never converted to zeros/empty lists; INV-I2 asserts role gating.
5. **Capability acceptance**: F1–F16 parity matrix (`FEATURE_PARITY_MATRIX.md`) mapped to
   page/API tests; `PROD-003` requires all pass plus shadow agreement and the populated-DB
   upgrade.
6. **Minimal E2E**: reuse existing patterns; optional targeted browser smoke if available —
   no new E2E infrastructure/framework dependency is required.

Tests never touch real providers or production data and contain no PII/secrets; fixtures
live beside dashboard tests or under the contracts fixtures path. Any test failure caused
by contract drift is fixed in the adapter/backend, not by weakening the test.

## 9. Cutover, rollback and removal

- Dashboard pages are not deployed separately for backend migration; they stay on existing
  bundles. Cutover is per backend capability flag in `PROD-001`
  ([`api-migration.md`](api-migration.md)); shadow mode compares read-only legacy vs new
  responses before switching. If a page regresses, flip the capability flag to `Legacy` —
  no frontend rollback required while legacy paths remain.
- Inertia controllers may move under refactored modules only if page props/routes/redirects
  stay identical; routing names/URLs (short aliases and `/console/*` canonical paths) stay.
- No dashboard component is removed during migration; removal of compatibility read-model
  adapters happens after telemetry shows no legacy traffic and `PROD-003` passes
  (`legacy-removal.md`). If legacy read endpoints are retired, dashboard already consumes
  identical envelopes from the new adapters.
- Rollback/point of no return follows [`rollback-strategy.md`](rollback-strategy.md): flag
  flip while adapters exist; after contract removal restore/PITR is last resort.

## 10. Task mapping and acceptance

| Task | Responsibility | Acceptance |
| --- | --- | --- |
| `PROD-001` | API adapters + fixtures + flags for `/v1` and Inertia props | Coverage test: every route/page contract covered; props/JSON parity |
| `ANA-004` | Dashboard/usage reads from projections + DataFusion with parity | Overview/usage/analytics envelopes + freshness/error states match |
| `SEG-006` | Segmentation API/dashboard compatibility and cutover | Rule AST/preview/snapshot/export contracts unchanged; shadow agreement |
| `WF-002` | Journey runtime migration | Graph/definition/run vocabulary preserved; scenario tests |
| `INT-002`/`INT-003` | Channel/connector/webhook migration | Manifests/catalogue/OAuth/routes/feedback envelopes preserved |
| `SRCH-004` | Search API integration | Profile search results/envelopes/relaxed states congruent (`SRCH-001`..`003`) |
| `ID-001` | Identity core refactor | Profile/consent/merge/erasure props/JSON preserved |
| `LIFE-002`/`LIFE-003` | Retention/erasure | Privacy page states, completion reports and exports preserved |
| `PROD-002` | Dashboard verification (this doc) | Existing tests + page fixtures + state matrix + contract guard pass; **no visual redesign**; contract-only diffs reviewed |
| `PROD-003` | Feature parity acceptance | F1–F16 pass; shadow agreement; upgrade validated; gates `LEG-*` |

## 11. Non-goals and risks

- No visual redesign, no new pages/navigation, no frontend framework change, no new
  required client dependency, no API version bump.
- **R-11** (dashboard breakage from response drift) and **R-12** (segment evaluator
  divergence) remain open until `PROD-001`/`PROD-002`/`SEG-006` evidence and shadow
  comparisons exist; this plan defines the guard, not the proof.

## PROD-002 verification guard (code-first pass)

- Added frozen page/state fixture `apps/openengage/tests/fixtures/dashboard_pages.json`
  covering every `resources/js/pages/Dashboard/*.tsx` page with required props and
  loading/empty-or-validation/error/permission states, accepted contract-only diffs = none.
- Added `apps/openengage/tests/dashboard_migration_guard.rs` guard test that fails when
  pages or state coverage drift or accepted diffs are added without review; asserts the
  client API layer surfaces problem-details/errors rather than substituting empty results.
- Dashboard remains visually/structurally unchanged (no files under `resources/js` modified).
- Deferred in code-first pass: running `npm run test:unit`, `types:check`, build and the
  PG-backed server parity suites (`dashboard_parity.rs`, `dashboard_reads.rs`,
  `overview_usage_http.rs`) plus browser smoke; no contract diffs reported yet.

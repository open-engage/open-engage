# Product capabilities and dashboard inventory

Evidence: dashboard pages under `apps/openengage/resources/js/pages/Dashboard/`,
components under `resources/js/components/`, API registration in
`apps/openengage/src/routes/api.rs`, handlers in `apps/openengage/src/http/handlers/`,
schema in `docs/specs/02-database-schema.sql`, README. Verified at HEAD `4606307`.

## 1. User-facing feature inventory

| # | Capability | Dashboard pages / components | Backend modules | API surface (representative) | Persistence / processing dependencies | Preservation requirement |
| --- | --- | --- | --- | --- | --- | --- |
| F1 | **Overview / workspace health** | `Overview.tsx`, `components/overview/*` (KPIs, engagement chart, activity feed, channel performance, active journeys, diagnostics, setup guide) | `storage::dashboard`, `handlers/dashboard/overview.rs`, `analytics.rs`, `metrics` | `/v1/dashboard/*`, `/v1/engagement/summary`, `/v1/analytics/event-volume` | events, profiles, sends, journeys, usage counters, `analytics.event_volume_hourly` | Keep widgets, labels and states; data source may change. Setup guide must reflect real state. |
| F2 | **Customer profiles / directory** | `Profiles.tsx`, `ProfileDetail.tsx`, `components/profiles/*` (table, filters, inspector, timeline, merge, consent, suppression, erasure, DSAR export, bulk bar) | `engine::identity`, `engine::security`, `storage::identity`, `storage::security`, `handlers/profiles.rs`, `dashboard/profiles.rs` | `/v1/profiles` (list/get/update/delete), `/v1/profiles/{id}/events`, `/consents`, `/export/{id}`, merge/unmerge, suppressions | `identity.*`, `events.events`, vault, erasure saga, exports | Segment builder and profile views must keep working; event timeline must show merged history. |
| F3 | **Segment builder** | `Segments.tsx`, `SegmentBuilder.tsx`, `SegmentDetail.tsx`, `components/segments/RuleBuilder.tsx`, `RuleEditor.tsx`, `lib/segmentRule/*` (model, sections, composer) | `engine::segments` (rules, evaluation, reconcile, static CSV, snapshots), `storage::segments`, `handlers/segments.rs` | `/v1/segments` CRUD, preview/count, members, export, snapshot, static lists, runs | `segments.*`, `events.events` (rolling windows), profiles | Must preserve rule language, sections/suggestions, preview/count semantics, snapshot/list provenance, freshness display. Backend evaluator/planner may be replaced. |
| F4 | **Static audiences / snapshots / CSV lists** | Segment detail actions, imports of members | `engine::segments::static_csv`, snapshots | `/v1/segments/{id}/snapshot`, member import/export | `segments.segment_membership`, `segment_snapshots`, `segment_identity_moves` | Preserve materialised membership, provenance after source deletion, identity merge/unmerge behavior, erasure consistency. |
| F5 | **Journeys / automation canvas** | `Journeys.tsx`, `JourneyDetail.tsx`, `components/journeys/JourneyCanvas.tsx`, `lib/journeyGraph.ts` | `engine::journeys` (definitions, transitions, worker, scheduler), `storage::journeys` | `/v1/journeys` CRUD/publish/revisions/runs | `journeys.*`, `journey_signals`, `journey_waiters`, profiles/segments | Preserve triggers (event, audience, scheduled, on-demand), waits, conditions, splits, webhook/partner steps, goals, re-entry, frequency cap, quiet hours. |
| F6 | **Delivery: email/SMS/push/in-app** | `Sends.tsx`, `DeliveryLogs.tsx`, `components/delivery/*`, `ChannelSetup.tsx`, `Channels.tsx`, `components/channels/*` | `engine::delivery`, `engine::channels`, `storage::delivery`, `storage::channels`, `connectors::channels/*` | `/v1/sends`, `/v1/templates`, `/v1/destinations`, `/v1/channels*`, provider callbacks, unsubscribe | `delivery.send_ledger`, `send_attempts`, `suppressions`, `templates`, `provider_events/responses`, channel connections/routes/limits | Preserve provider catalogue, routing, test/verified states, delivery logs, retryability labels, suppression/consent gating. |
| F7 | **Templates** | Template editing in delivery pages | `handlers/delivery/templates.rs`, `storage::delivery` | `/v1/templates` | `delivery.templates` | Preserve versioning/status and channel association. |
| F8 | **Signed outbound webhooks / destinations** | `Destinations.tsx`, `Integrations.tsx` | `engine::delivery::outbound`, `storage::delivery` | `/v1/destinations`, outbound event APIs | `delivery.destinations`, `outbound_webhook_events` | Preserve signing, retry/lease behavior and DLQ/manual disposition UX. |
| F9 | **Integrations / marketplace / connectors** | `Integrations.tsx`, `ConnectorSetup.tsx`, `ConnectorRuns.tsx`, `components/console/*` | `engine::connectors` (runtime, snapshot, pii, worker), `storage::delivery::connectors`, `connectors::providers/*` | `/v1/connectors/catalog`, `/connections`, `/flows`, `/deliveries`, OAuth start/callback | `delivery.connector_*`, `delivery.jobs`, `operator_dispositions`, segment membership | Preserve provider catalogue (Meta, TikTok, Google Ads, GA4, Slack, HubSpot, Mailchimp, etc.), OAuth, test/activate flow, sync runs and delivery ledger. |
| F10 | **Imports** | `Imports.tsx`, `ImportDetail.tsx`, `components/imports/*`, `import-create-dialog.tsx`, `import-steps.tsx` | `engine::import_engine` (mapping, validation, preview, batch, worker), `storage::imports` | `/v1/imports` presets, upload, dry-run, run/pause/cancel, errors/report/export | `app.import_jobs/files/errors`, profiles/events | Preserve mapping presets, dry-run diff, row-level errors, resumability/lease fencing, export. |
| F11 | **Privacy, consent, retention, DSAR, erasure** | `Privacy.tsx`, `components/profiles/erasure-dialog.tsx`, `consent-dialog.tsx`, `suppression-dialog.tsx` | `engine::security` (erasure saga), `storage::security`, `handlers/privacy.rs` | `/v1/privacy/erasure*`, consents, DSAR export, retention | `identity.deletion_requests*`, `pii_vault`, `key_destruction_ledger`, retention jobs | Preserve consent as source of truth, append-only consent history, vault key destruction, erasure step ledger/audit, remote-action reporting. |
| F12 | **Governance: accounts, roles, API keys, invitations, SSO/WebAuthn, audit** | `pages/Login.tsx`, `InviteAccept.tsx`, `Dashboard/Audit.tsx`, `components/console/{team-tab,roles-matrix,api-keys-tab,oidc-provider-card,privacy-audit-tab}.tsx` | `engine::accounts`, `storage::accounts`, `handlers/admin.rs`, `console_accounts.rs`, `webauthn_oidc.rs`, `http/auth.rs` | console `/login`, `/invite/accept`, `/v1/admin/*`, `/v1/audit-log` | `app.users/roles/role_permissions/api_keys/invitations/audit_log`, OIDC/WebAuthn | Preserve scope/role enforcement, one-time secret display, audit verification and capability clarity. |
| F13 | **Usage / limits / operator ops** | `Usage.tsx`, diagnostics in Overview | `storage::analytics`, `storage::metrics`, `handlers/ops.rs`, `dashboard/operations.rs` | `/v1/usage`, `/v1/limits` | `app.usage_counters`, `app.limits`, analytics | Preserve honest accounting and limit semantics; may be recomputed from new rollups. |
| F14 | **Exports / DSAR downloads** | Download links in UI | `storage::security`, `analytics.export_jobs` | `/v1/exports/{id}`, profile/segment export | `analytics.export_jobs`, export files | Preserve bounded, streaming, resumable export generation and file lifecycle. |
| F15 | **SDKs** | n/a (client libraries) | `sdks/web-js`, `sdks/ios`, `sdks/android`, `sdks/server-rust` | HTTP ingest + receipts | SDK local buffers/outboxes | Preserve wire contracts (receipt v2 with v1 fallback), message-id stability, retry/backoff, offline durability for browser/mobile. |
| F16 | **API surface** | n/a | REST handlers | `/v1/events` ingestion, profiles, segments, journeys, delivery, privacy, imports, admin, connectors, channels, analytics | all above | Contracts may be redesigned, but existing product flows and documented acceptance criteria must reach parity; stable migration window required. |

## 2. Dashboard components that can remain unchanged

The dashboard is Inertia/React and consumes server-provided page props and `/v1/*`
responses. It can remain visually and structurally unchanged if:

- server-rendered props and JSON endpoints keep their field names/semantics during
  migration, or compatibility adapters translate the new API into existing shapes;
- rule-building components (`components/segments/*`, `lib/segmentRule/*`) keep the same
  rule AST/JSON contract or a versioned translation layer is provided;
- journey graph helpers and canvas node vocabulary stay compatible;
- marketplace/channel catalog components keep provider keys/asset manifests;
- existing loading/empty/error/permission states remain representable.

Components that require **no** change: all `components/ui/*`, layout, navigation, most
presentational components (`overview/*`, `channels/*`, `delivery/*`, `profiles/*`).
Components that may need small contract adaptation later: `lib/api.ts`, page data loaders
if response envelopes change, `lib/types.ts`.

## 3. Backend contracts likely to require redesign

- Event ingestion persistence/receipt internals (wire receipt v2 semantics should stay).
- Segmentation evaluation and membership refresh internals (rule JSON stays).
- Dashboard read queries and rollups (response shapes stay).
- Search/filter endpoints for profiles/events (may move to new index; response shapes stay).
- Migration bootstrapping (`migrators` DDL embedding + duplicate migration paths).
- Worker scheduling and durable execution primitives.
- Analytics rollup maintenance (currently triggers on `events.events`).

## 4. Known defects / debt affecting user-visible behaviour

Derived from archived audit documents (independently spot-checked against code structure) and
current schema:

- Rolling-window segment freshness depends on sweep cadence (≈1 tick per 50 profiles in the
  archived review); cannot promise 5 s p95 on large workspaces.
- Scheduled journeys load user-ID lists before creating runs (archived review; `schedule_fanout_members` tables mitigate duplication but not peak load).
- Preview is a bounded 500-profile sample; count may differ from full population.
- Provider delivery outcomes distinguish accepted vs processed only partially; remote
  reconciliation is not provable for every provider.
- OAuth callback state not single-use (archived review).
- Dashboard Overview and some pages used expensive exact lifetime counts (archived capacity
  plan) — improved to usage counters in the latest commit, but Governance/usage API still
  computes exact retained totals.
- Import dry-run error states and a few operator UX gaps recorded in archived review.

## 5. Acceptance criteria (product parity, high level)

1. Every feature in §1 has an automated end-to-end acceptance test against the new backend
   (HTTP + disposable PostgreSQL) before its legacy path is removed.
2. Dashboard page snapshots/components render without visual redesign; existing unit tests
   (`npm run test:unit`) and `types:check` pass unchanged or with contract-only diffs.
3. Rule definitions created on the old backend evaluate to identical membership on the new
   engine for a fixture corpus of definitions/events (including late events and identity
   merges).
4. Receipt v2 ingestion contract (counts, per-record results, duplicate vs rejected
   semantics, v1 fallback) passes the existing `sdk_pipeline` verification plus new tests.
5. Consent/suppression gating, erasure completeness (local + vault key destruction + remote
   action reporting) and audit chain verification meet `SYSTEM_INVARIANTS.md`.
6. All existing tests continue to pass throughout migration; legacy removal only after
   parity tests are permanently moved to the new path.

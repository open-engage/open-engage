# Open-Engage dashboard implementation plan

Reviewed 2026-12-29 against the working tree in scallop. [Stitch project 16224502689391426209](https://stitch.google.com/projects/16224502689391426209) was updated at 04:57:57 UTC. Stitch MCP returned seven 1440 × 1024 desktop designs and one design system, Open-Engage Control Room. The comparison uses the exported HTML, embedded interaction states and design Markdown. No rendered screenshot comparison has been performed yet.

| File | Stitch screen | Node | Existing entry points |
| --- | --- | --- | --- |
| 0 | Overview — Operational Command Center | `node_13882335144995393032` | / |
| 1 | Profiles & Unified Timeline | `node_8255014988110076207` | /profiles, /profiles/{user_id} |
| 2 | Segment Builder | `node_5296105362425446914` | /segments/new, /segments/{segment_id}/edit |
| 3 | Journey Canvas | `node_16262879468712407063` | /journeys/{journey_id} |
| 4 | Imports & Migrations | `node_7996641846208419697` | /imports, /imports/{import_id} |
| 5 | Delivery Logs & DLQ | `node_1265031626732512867` | /delivery-logs, /sends |
| 6 | Governance & System Config | `node_1306407409869331517` | /usage, /audit, /privacy |

To refresh, use Stitch list_screens and download_file with each htmlCode.name, then list_design_systems for asset canvas_node_node_10814622975038011344. For this handoff, local files 0.html through 6.html and DESIGN.md are in /tmp/scallop-stitch.2CFnv9. Treat exports as reference material only. Keep sample people, performance figures, placeholder links, role simulators and state toggles out of the product.

## Implementation contract

Work in the current checkout. Preserve existing uncommitted work, legacy /console aliases, typed storage reads, bounded workers, and the contracts recorded in [runtime audit](../audit/RUNTIME-AND-DATA-FLOWS.md) and [owner parity](../audit/DASHBOARD-OWNER-PARITY.md). Paths below are relative to apps/openengage, with UI paths under resources/js and page names under pages/Dashboard. The dashboard is Rust + Inertia + React. Keep resources/js/components/ui unchanged. Compose existing shadcn primitives, shared.tsx, ConfirmDialog, usePermissions and lib/api. Keep rule evaluation, dispatch policy, redaction and authority on the server.

Implement A first, then B through H in order. Each step ships its read model and tests alongside its UI. Complete supported parts before advancing. Track unsupported capabilities in I with concrete missing dependencies. Keep separate changes for schema, behavior and styling when possible. Do not change the running database to test a migration.

### A · Shell and navigation across all seven views

- [x] layouts/DashboardLayout.tsx already has a 52px bar, mobile sheet, breadcrumbs, session controls and Cmd/Ctrl K. Replace the fixed 15rem desktop column with 232px expanded and 60px collapsed. Store the preference, retain accessible labels, restore focus after closing overlays and keep the mobile sheet independent.
- [x] Use lib/navigation.ts as the shared source for sidebar, command search and G then P/S/J/I/D/C. Test timeout, Escape, modifiers, editable targets and open dialogs. Give team, keys and limits reloadable /usage?tab=roles|keys|limits links. Keep privacy, sends, destinations and audit directly accessible. Connect Channels to actual configured channels and webhook destinations. Use real actionable counts for badges. Hide unknown counts and distinguish worker readiness from provider connectivity.
- [x] Scope visual changes to the console wrapper. Follow the project's existing light and dark themes. In dark mode target #09090B canvas, #18181B cards, #27272A borders and indigo primary. Apply square geometry locally, 1px dividers, 2px focus, 24px outer padding, 16px gutters, 36–40px data rows and 48px table headers. Use existing Phosphor React icons, Noto Sans headings (14–24px), Raleway controls (12–13px), tabular numbers and Fira Code or local mono fallback for identifiers. Use text alongside semantic color. Limit motion to short transitions and honor reduced motion.

### B · Delivery operations and redaction (5)

- [x] DeliveryLogs.tsx already has a sheet, destination/status filters, selected replay and partial feedback. dashboard/operations.rs loops over destinations, fetching up to 100 per destination. Replace with a bounded storage query with stable time + ID cursor, filtered totals and explicit source. Combine webhook records and send ledger summaries without routing sends into webhook replay. Add channel, response code and retryability filters. Derive eligibility from backend policy independently of displayed HTTP status.
- [x] Review dashboard.rs outbound_json and all consumers. Replace raw payload and endpoint exposure with a server-side allowlist for inspector and clipboard. Show the 520px sheet with safe request and available response fields. Omit credentials, endpoint query strings, identifiers requiring masking and untrusted nested data. If response bodies were never captured, say so. Verify serialized props and clipboard values.
- [x] Implement Discard with Reason for eligible terminal items. Add a durable operator disposition keyed by source and ID, bounded nonblank reason, actor and timestamp. Check management scope and CSRF. Lock and recheck the original in the same transaction as audit and disposition, synchronize with delivery/outbound.rs replay and block subsequent replays. Preserve original history. Never discard an active lease or automatically retry ambiguous sends. Return per-item outcomes and keep unresolved rows selected. Test two operators racing, stale selection, audit failure rollback, permissions, mixed results and cursor ties.

### C · Profiles and unified timeline (1)

- [x] Profiles.tsx supports q and status, paged rows and a separate ProfileDetail page. Extend dashboard/profiles.rs and crates/storage/src/dashboard.rs with validated consent filters and removable multi-attribute chips, applied before counts and pagination. Return masked contact, membership names, consent summary and last event in bounded reads. Reset page on query changes. Show distinct initial, loading, empty, filtered-empty and error states.
- [x] Open a 720px inspector from a row, preserving query, page, scroll, keyboard focus and full-detail links. Reuse components/profiles, including timeline and abortable export. Fetch only selected profile data. Handle fast switches, merged/erased results, missing attributes and denied reads. Show identity, timezone, actual channel eligibility and chronological activity. Keep typed user ID erasure confirmation and background job tracking. Do not weaken it to the mock's generic ERASE.
- [x] Add explicit page selection, clear it on filter changes, and show a count with CSV export, tag and suppress actions. Export only authorized fields with safe CSV quoting and spreadsheet formula handling. Define tags as an additive deduplicated set with atomic updates and erasure coverage. Reuse existing suppression semantics and reason validation. Gate mutations individually and report partial failures. Test masked fields, concurrent tag edits, duplicate selection, suppression and stale responses.

### D · Segment authoring (2)

- [x] Keep the nested visual builder, JSON fallback, discard dialog, preview and post-save refresh. Tighten the two-column layout with sticky preview, AND/OR group structure, field-level errors and linked sample profiles. Preserve opaque rules on mode switches.
- [x] lib/segmentRule/model.ts exposes gte/lte event counts. Represent a positive exact count as paired bounds in an AND group when compatible with existing rule limits. Test nested OR, serialization and backend parity. For consent, introduce a typed predicate across domain validation, storage inputs, preview and worker evaluation. Enqueue reevaluation on consent changes, including imports and revocations. Never infer permission from a profile attribute.
- [x] Return measured duration and reachable counts using actual consent, suppression and contact state. Label the denominator and partial coverage when only 500 profiles were checked. Do not extrapolate sample matches to a population total. Test 0/500/501 profiles, missing channels, stale previews and preview vs saved membership.

### E · Journey canvas (3)

- [x] JourneyDetail.tsx and components/journeys/JourneyCanvas.tsx have graph layout, selection, inspector, definition editing, validation and activation. Add zoom, fit, pan, minimap and keyboard traversal. Keep connectors aligned and inspector about 340px wide on desktop. Use a sheet on narrow views.
- [x] Bind editable trigger, wait, branch and action fields to one draft definition. Preserve advanced JSON. Save before validating the persisted revision, invalidate stale validation after edits, link issues to nodes, and require valid current version and permission before publish. Show actionable missing-template errors from actual validation. Use supported re-entry values. Timed caps require durable enforcement before offering 24h/7d choices.
- [x] Aggregate entries, waiting counts, branch decisions and goals by version and node where recorded. Separate live state from cumulative counts. Test branching, cycles, disconnected nodes, missing templates, unsaved changes, stale versions and duplicate publish.

### F · Imports and migrations (4)

- [x] components/import-create-dialog.tsx currently accepts files and mapping text. ImportDetail already exposes counters, linked dry runs, report, CSV/JSONL errors, pause/resume/cancel. Connect these in Source → Map fields → Dry-run diff → Run & reconcile. Link directly to the job for reload and recovery.
- [x] Expose the 15 embedded definitions under crates/engine/resources/import_presets via the existing engine catalog. Group by source and entity, including Braze, Insider, dEngage, Customer.io, Salesforce and generic formats. Provide bounded, redacted sample rows with target selectors, skip/unmapped counts, required ID checks and advanced YAML/JSON round trip. Use the existing parser. Do not load whole uploads into browser memory.
- [x] Render only measured created, updated, unchanged and invalid counts. Distinguish sampled vs complete runs. Invalidate the dry run on changed inputs and enforce the fingerprint server-side. Preserve re-selection when files are no longer available. Show validation errors, reconciliation totals and safe error downloads. Test quoted CSV, malformed NDJSON, duplicate columns, unsupported compression, changed mapping, interrupted jobs and opt-out preservation.

### G · Campaign overview (0)

- [x] Overview.tsx currently uses five inventory metrics, readiness, status totals, recent journeys and audit entries from dashboard/overview.rs. Keep operational diagnostics accessible. Add the four KPI layout, range selector (1h/24h/7d/30d), delivered and engaged time series, channel table, top journeys by entry volume and activity feed. Wire failed sends and review links to matching B filters.
- [x] Implement typed bucket queries under crates/storage. Use UTC half-open intervals and equal preceding windows for deltas. Deduplicate provider feedback per logical send and goals per run. Define goal conversion as the share of entered runs in the selected cohort with a recorded goal by the cutoff. Show unavailable data distinctly from measured zero, including missing open/click telemetry and zero denominators. Include a keyboard-accessible table equivalent. Test duplicate feedback, UTC boundaries, empty ranges, partial provider support and unavailable journey reads.

### H · Governance (6)

- [x] Usage.tsx, components/console, Audit and Privacy already cover team management, one-time keys, rotation, revocation and chain verification. Use A tab URLs, browser history and an audit preview linked to the full log. Replace hardcoded ROLE_SCOPES with backend-derived capabilities distinguishing owner-only operations from admin. Retain last-owner protection, self-disable warning and one-time secret handling.
- [x] Show configured channel and limit units with their source and enforcement status. Keep environment-owned values read-only. For supported mutable limits, implement validated owner-only versioned changes, audit and worker enforcement before showing Save/Discard. Test unauthorized writes, concurrent edits, reload, validation and actual throttling.

### I · Product extensions that require separate contracts

The mock shows features beyond current v1. Keep each dependent control hidden or explicitly unavailable until the following work is complete.

| Design feature | Prerequisite and acceptance |
| --- | --- |
| OIDC, invites, MFA, editable Growth/Analyst roles | Resolve [v1 exclusions](../specs/04-security-and-reliability.md), specify account linking, recovery and role migration. Verify owner access survives migration and revocation takes effect. Keep local roles today. |
| Push, in-app, token counts and per-locale fallback | Specify channel adapters, consent, token lifecycle, template localization and erasure. Verify delivery receipts and revoked-token behavior with a fake provider before exposing controls. |
| Opens, taps, clicks and attributed conversions | Establish lawful collection policy, event identity, deduplication, attribution window and retention. Reconcile aggregates against recorded fixtures. |
| Quiet hours and timed entry limits where absent | Define timezone fallback, daylight-saving behavior and concurrent entry semantics. Test durable resume and duplicate signals before exposing settings. |

## Verification and handoff

1. Record the current diff and baseline checks. Add focused failing tests for each new behavior. Keep changes small and typed. For migrations update schema notes, readiness and fresh/upgrade tests together. Document API changes and error responses.
2. Run scripts/check-quality.sh quick, then required with OPENENGAGE_TEST_DATABASE_URL pointing at an isolated disposable PostgreSQL service. Run dashboard lint and changed-file formatting from apps/openengage. Verify no base UI edits relative to the starting tree.
3. Exercise all seven routes using synthetic fixtures as owner, admin and member. Check keyboard only, focus return, deep links, loading, denied, empty and failed requests. Compare captures at 1440×1024, 1280×800, 1024×768 and 390px wide. Keep tables scrollable within their panels. Never send live messages or erase real profiles.
4. Update checkboxes only after verification. Report changed paths, migration needs, commands and results, screen differences and each unresolved dependency. A passing build alone does not establish visual parity.

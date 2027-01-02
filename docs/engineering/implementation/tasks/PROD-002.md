> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# PROD-002 — Dashboard migration verification (no visual redesign)

- **Milestone:** M11
- **Priority:** high
- **Owner role:** frontend-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** PROD-001
- **Referenced ADRs:** ADR-022 (`docs/engineering/adr/ADR-022-migration-strategy.md`), ADR-016
- **Referenced specifications:** `docs/engineering/migration/dashboard-migration.md`, `docs/engineering/FEATURE_PARITY_MATRIX.md`, `docs/engineering/PRODUCT_CAPABILITIES.md`
- **Estimated complexity:** M

## Objective
Prove the Inertia/React dashboard continues to work unchanged on the reconstructed backends: tests pass, loading/empty/error/permission states remain correct, and no visual redesign or unintended contract diffs are introduced.

## Existing components affected
- `apps/openengage/resources/js/pages/Dashboard/`: `Overview.tsx`, `Profiles.tsx`, `ProfileDetail.tsx`, `Segments.tsx`, `SegmentBuilder.tsx`, `SegmentDetail.tsx`, `Journeys.tsx`, `JourneyDetail.tsx`, `Sends.tsx`, `DeliveryLogs.tsx`, `Channels.tsx`, `ChannelSetup.tsx`, `Destinations.tsx`, `Integrations.tsx`, `ConnectorSetup.tsx`, `ConnectorRuns.tsx`, `Imports.tsx`, `ImportDetail.tsx`, `Privacy.tsx`, `Usage.tsx`, `Audit.tsx`
- `apps/openengage/resources/js/components/` (`overview/*`, `profiles/*`, `segments/*`, `journeys/*`, `delivery/*`, `channels/*`, `console/*`, `imports/*`, `ui/*`)
- `apps/openengage/resources/js/lib/`: `api.ts`, `types.ts`, `segmentRule/*`, `journeyGraph.ts`, `channels.ts`, `connectors.ts`, `deliveryFeedback.ts`, `integrations.ts`, `providerAssets.ts`, etc.
- Existing tests: `apps/openengage/resources/js/pages/Dashboard/*.test.ts`, `lib/*.test.ts`, and server-side `apps/openengage/tests/dashboard_parity.rs`, `dashboard_reads.rs`, `overview_usage_http.rs`
- Inertia page controllers/props under `apps/openengage/src/console/` and `http/handlers/dashboard*`

## Expected new components
- Page-level smoke/fixture test harness (Vitest/component or API fixture driven) covering each dashboard page with legacy and new backend responses.
- Contract-diff guard: snapshot/type checks that fail on unexpected response envelope changes and allow only reviewed contract-only diffs.
- Test fixtures for loading/empty/error/permission states derived from real backend contract fixtures (PROD-001).
- Documented list of accepted contract-only diffs (expected none or minimal per migration/dashboard-migration.md).

## Scope (what must be built)
- Run and fix existing dashboard unit tests (`npm run test:unit`) and type checks (`types:check`) against reconstructed API contracts.
- Add page-level fixtures/smoke tests covering every Dashboard page + key components (rule builder, journey canvas, delivery logs, erasure dialog) rendering/loading/empty/error/permission states.
- Verify `/v1` and Inertia props contracts match dashboard expectations; review any contract-only diffs explicitly (no visual redesign).
- Verify client API layer (`lib/api.ts`) error handling preserves explicit states rather than empty/zero substitution.
- Keep visual structure/styles/navigation unchanged; any incidental diff must be contract-only and reviewed.
- Document verification results and evidence in dashboard-migration/migration status.

## Explicit non-goals
- No visual redesign, UX polish, new pages, or navigation changes.
- No frontend feature changes outside contract adaptation deemed necessary (which must be contract-only and reviewed).
- No backend implementation (PROD-001 adapters own).
- No browser E2E infrastructure beyond existing patterns unless minimal harness needed; no production dependency changes without review.

## Required interfaces
- Dashboard consumes PROD-001 adapters; types in `resources/js/lib/types.ts` remain source of client contract.
- Test fixture format mirrors `/v1` envelopes and Inertia page props (frozen fixtures).
- Error problem-details shape consumed by `lib/api.ts` preserved; tests assert error/empty/loading/permission branches.
- Feature-flag/capability variants exercised in tests (legacy vs new backend responses) where responses differ in transport but not envelope.

## Data model requirements
- No persistence changes in this task.
- Test fixtures stored under dashboard test locations/fixtures; no PII/secrets.
- Any contract-only type adjustment documented with rationale and reviewed; no silent type looseness.

## Correctness invariants
- INV-R4: dashboard surfaces backend errors explicitly; no empty-list/zero substitute on failure.
- INV-I2: permission/role states preserved in UI (roles matrix, hidden/disabled actions).
- YAML acceptance: dashboard unit/type tests pass; page-level fixtures/smoke tests pass; loading/empty/error/permission states remain correct; no visual redesign; contract-only diffs reviewed.

## Implementation requirements
- Execute existing test commands and record results; fix test failures caused by contract drift in adapters, not by weakening tests.
- Build smoke/fixture coverage per page using deterministic fixtures; avoid brittle snapshots (focus on semantics/states/props).
- Verify all pages in PRODUCT_CAPABILITIES §1 render with representative props; include empty/loading/error/permission variants.
- Review diffs under `resources/js` and reject unintended visual/structural changes.
- Document accepted contract-only diffs (if any) with reviewer sign-off.

## Error handling requirements
- UI error branches tested for backend unavailable/503/problem-details; no silent empty/zero fallback.
- Component failures/loading edge cases covered; permission-denied states tested.
- Test harness failures fail CI loudly.

## Concurrency requirements
- No new concurrency behavior; tests deterministic (no flaky timers/network). Mock timers/async where needed.

## Resource constraints
- Test suite runtime bounded; fixtures small; no network access in unit/page tests (mock/fixtures).
- Avoid adding heavy test dependencies; prefer existing Vitest/testing stack.

## Security requirements
- Fixtures must not include real PII/secrets; role/permission state tests cover sensitive actions (API keys, erasure, audit).
- No client-side exposure of secrets or admin-only data; regression check against existing behavior.
- XSS/rendering safety unchanged; no new `dangerouslySetInnerHTML` etc.

## Migration requirements
- Verification covers dashboard on new backend via PROD-001 flags; results recorded in migration docs.
- No migration changes; dashboard remains unchanged per ADR-022.
- Rollback compatible: tests run against both legacy/new adapter modes where applicable.

## Observability requirements
- Test/CI reporting for dashboard checks; migration evidence recorded in docs/CI artifacts.
- No new production telemetry needed.

## Test requirements
- Unit tests: existing Vitest suite passes; updated only for reviewed contract-only diffs.
- Integration tests: page-level fixtures/smoke per Dashboard page; server-side dashboard parity/reads tests (`dashboard_parity.rs`, `dashboard_reads.rs`, `overview_usage_http.rs`) pass.
- Failure/fault tests: error/unavailable backend state renders explicit error UI; permission-denied and loading/empty states covered.
- Benchmark requirements: none (suite runtime tracked).

## Acceptance criteria
- Dashboard unit/type tests pass; page-level fixtures/smoke tests pass.
- Loading/empty/error/permission states remain correct.
- No visual redesign; contract-only diffs reviewed.

## Rollback strategy
- Frontend changes limited to contract-only reviewed diffs/tests; revert commits if needed. No data/schema changes. Backend flag rollback (PROD-001) keeps dashboard compatible.

## Legacy removal requirements (if any)
- None; no legacy removal here.

## Review requirements
- product: no visual/product behavior regression, state coverage completeness.
- architecture: contract verification approach, avoidance of brittle tests/type weakening.

## Known risks
- R-11 (dashboard breakage/response drift); PRODUCT_CAPABILITIES notes some existing UX/contract gaps (preview count semantics, import errors) that must not be worsened.

## Blocking questions
- None directly; OQ-14 compatibility window affects long-term adapter/dashboard contract maintenance.

## Evidence / references
- `docs/engineering/migration/dashboard-migration.md`, `docs/engineering/FEATURE_PARITY_MATRIX.md` (F1-F16), `docs/engineering/PRODUCT_CAPABILITIES.md`, ADR-022, TASK_GRAPH.yaml PROD-002.

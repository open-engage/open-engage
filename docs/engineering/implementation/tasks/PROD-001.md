# PROD-001 — API compatibility adapter layer and contract test suite

- **Milestone:** M11
- **Priority:** critical
- **Owner role:** api-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** ING-004, SEG-006, ANA-004, INT-004, WF-002, SRCH-004
- **Referenced ADRs:** ADR-022 (`docs/engineering/adr/ADR-022-migration-strategy.md`), ADR-016, ADR-005
- **Referenced specifications:** `docs/engineering/migration/api-migration.md`, `docs/engineering/specifications/sdk-protocol.md`, `docs/engineering/migration/rollback-strategy.md`
- **Estimated complexity:** L

## Objective
Let the unchanged dashboard and clients run on reconstructed backends through a compatibility adapter layer covering all `/v1` endpoint groups, with preserved wire contracts, problem-details/status codes and per-capability feature flags for cutover and rollback.

## Existing components affected
- `apps/openengage/src/routes/api.rs` (route registration per handler module)
- `apps/openengage/src/http/handlers/`: `ingest.rs`, `profiles.rs`, `segments.rs`, `journeys.rs`, `delivery.rs`, `privacy.rs`, `imports.rs`, `admin.rs`, `workflows.rs`, `connectors.rs`, `channels.rs`, `analytics.rs`, and submodules
- `crates/contracts/src/lib.rs`, `crates/contracts/fixtures/wire.json`
- `apps/openengage/src/http/middleware/` (IdempotencyKey, auth)
- `apps/openengage/src/config/runtime.rs` (feature flags/config)
- `apps/openengage/src/console/` (Inertia page props)
- Migrated backend services: ingestion engine, segment planner, analytics/projections, workflows, integrations ledger, search adapters

## Expected new components
- Compatibility adapter layer (per endpoint group/capability) translating legacy request/response envelopes to new backend services while preserving field names/semantics.
- Feature-flag registry per capability (ingest, profiles/identity, segments, journeys, delivery, connectors, privacy, imports, analytics, search, workflows) with fail-safe defaults.
- Contract test suite per `/v1` endpoint group using frozen fixtures + problem-details/status codes; golden parity harness comparing legacy vs new behind flag.
- Rollback/drain coordination hooks documented in api-migration/rollback-strategy.

## Scope (what must be built)
- Define adapter interface per endpoint group and wire into handlers; keep route paths/methods/auth/scopes/status codes/error codes/idempotency middleware unchanged.
- Feature flags per capability allow independent cutover and rollback without code deploy; defaults documented and safe.
- Extend `contracts/fixtures/wire.json` and add fixtures for every endpoint group (requests, responses, problem-details).
- Golden parity tests legacy vs new adapter responses on representative fixtures (documented differences only, e.g., explicitly allowed tolerances).
- Capability adapters delegate to new subsystems (ING-004, SEG-006, ANA-004, INT-004/ledger, WF-002, SRCH-004, ID-001 etc.) while legacy path still available for dual-run/rollback.
- Preserve Inertia console page props contracts needed by dashboard.
- Error availability states preserved (no zero/empty substitution on error; INV-R4).

## Explicit non-goals
- No dashboard visual/structural redesign (PROD-002 verifies unchanged dashboard).
- No removal of legacy route handlers/tables (LEG-* after PROD-003 gates).
- No new product features or API versions; compatibility window per OQ-14.
- No changes to SDK wire protocol beyond documented compatibility.

## Required interfaces
```rust
pub trait ApiAdapter {
    fn capability(&self) -> Capability;
    async fn handle(&self, req: AdapterRequest, ctx: &RequestContext) -> Result<AdapterResponse, ProblemDetails>;
}
pub enum BackendMode { Legacy, New, Shadow }
```
Flag resolution: central `CapabilityFlags` from config (env/settings) with default Legacy until cutover; shadow mode compares responses/logs divergence without affecting user response.

## Data model requirements
- No new domain tables required; flags/config stored in existing `app.settings`/config or env with audited changes if persisted.
- Contract fixtures checked into `crates/contracts/fixtures/` per endpoint group, versioned with tests.
- Shadow comparison logs/artifacts must avoid PII/secrets; bounded storage.

## Correctness invariants
- INV-R4: failures propagate as explicit errors/availability states matching legacy problem-details; no silent empty/zero substitution.
- INV-I2: auth/tenant scoping preserved per endpoint; compatibility layer cannot widen access.
- INV-I4: mutation audit preserved.
- YAML acceptance: compatibility adapters cover all `/v1` endpoint groups used by dashboard/clients; contract fixtures + problem-details/status codes preserved; feature flags allow per-capability cutover and rollback.

## Implementation requirements
- Enumerate endpoint groups from `routes/api.rs` + dashboard/client usage; adapter coverage test fails if an uncovered route exists.
- Preserve exact status codes, error codes/envelopes, headers (Retry-After, content types), pagination/cursor shapes, idempotency behavior.
- Flags evaluated consistently per request; shadow mode never mutates state twice (read-only shadow or isolated comparison).
- New backend errors mapped explicitly to legacy problem-details; unknown/unavailable mapped honestly to documented 5xx/availability state.
- Inertia console pages continue to receive props from adapters/new reads as cut over.

## Error handling requirements
- Adapter errors return legacy-compatible problem-details with preserved codes where defined; never leak internal details/stack/PII.
- Backend unavailable returns explicit availability error, not empty list/zero counts.
- Shadow comparison failures logged; never alter user response path.
- Unknown flag values fail startup validation loudly.

## Concurrency requirements
- Flags safe to change at runtime where supported; in-flight requests use consistent mode per request; no mixed legacy/new writes within a request.
- Dual-run/shadow comparisons do not duplicate mutating side effects; idempotency keys preserved.
- Per-capability cutover safe with concurrent worker/drain bridges.

## Resource constraints
- Adapter overhead bounded; no unbounded response buffering for streaming exports.
- Shadow comparison sampling bounded/configurable; no unbounded logs.
- Contract test suite runtime reasonable in CI.

## Security requirements
- Authn/authz/scopes/CSRF/rate limits applied at same points as legacy; adapters call shared middleware, never bypass.
- PII redaction in logs/traces; no secrets in fixtures/error bodies.
- Webhook/callback signature verification and OAuth contracts untouched.
- Endpoint coverage tests include permission/role states.

## Migration requirements
- Implements ADR-022 strangler-fig: dual-read/shadow -> per-capability flag cutover -> drain -> legacy removal later.
- Rollback instructions per capability in `migration/rollback-strategy.md`; flag back to Legacy preserves state compatibility (new backend writes visible/readable to legacy where needed or documented).
- Compatibility window per OQ-14 documented.

## Observability requirements
- Metrics: requests by capability/mode/status, adapter errors, shadow divergence counts, flag state.
- Tracing with correlation IDs and redaction.
- Alerts on adapter error spikes/divergence.

## Test requirements
- Unit tests: adapter request/response mapping, problem-details mapping, flag resolution, route coverage enumeration.
- Integration tests: contract suite per endpoint group against frozen fixtures; golden parity legacy vs new; permission states; dashboard client flows.
- Failure/fault tests: backend failure maps to explicit error; shadow failure doesn't affect response; flag rollback in-flight safety.
- Benchmark requirements: adapter overhead measured on representative endpoints per methodology.

## Acceptance criteria
- Compatibility adapters cover all `/v1` endpoint groups used by dashboard/clients.
- Contract fixtures + problem-details/status codes preserved.
- Feature flags allow per-capability cutover and rollback.

## Rollback strategy
- Per-capability feature flag switches to legacy path without deploy; rollback drills exercised per rollback-strategy. New-path writes must be readable/consistent with legacy while both exist; documented per capability.

## Legacy removal requirements (if any)
- None here; legacy handlers stay until PROD-003 parity and LEG-* removal tasks.

## Review requirements
- architecture: adapter boundaries, route coverage, flag/cutover design, no contract drift.
- product: dashboard/client flows preserved, error/permission/loading states compatible.

## Known risks
- R-11 (dashboard breakage/response drift), R-10 (dual-run divergence), R-20 (OQ-14 compatibility window).

## Blocking questions
- OQ-14 (API compatibility window/timeline) affects adapter lifetime and removal sequencing.

## Evidence / references
- `docs/engineering/migration/api-migration.md`, `docs/engineering/migration/rollback-strategy.md`, ADR-022, ADR-016, ADR-005, FEATURE_PARITY_MATRIX F16, PRODUCT_CAPABILITIES §1/§2, TASK_GRAPH.yaml PROD-001.

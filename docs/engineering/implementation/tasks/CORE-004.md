> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# CORE-004 — Repository architecture foundations: storage traits, crate/module boundaries, role flags

- **Milestone:** M01
- **Priority:** high
- **Owner role:** platform-architect
- **Status:** completed (2026-12-31; foundations integrated at `9c508a0`; criterion 2 SQL drain integrated at `c8278b9` with Low-note follow-up fixes at `b422bb9`; independently reviewed/approved)
- **Dependencies:** CORE-001
- **Referenced ADRs:** ADR-016, ADR-014
- **Referenced specifications:** `docs/engineering/adr/ADR-016-repository-architecture.md`
- **Estimated complexity:** M
- **Kind:** implementation; **parallelizable:** true

## Objective
Prepare seams for replacing storage/execution without a big-bang rewrite.

## Existing components affected
- `crates/engine` imports `crates/storage` directly
- SQL confined to `crates/storage` today [V]
- `apps/openengage/src/app.rs` in-process router/workers
- `crates/domain`, `crates/contracts`

## Expected new components
- `EventStore`, `EventReader`, `ProjectionStore` trait boundaries with existing implementations wrapped
- Documented crate/module dependency direction and role entry-point stub (`serve-api|worker|compaction|analytics`)

## Scope (what must be built)
- Introduce storage traits without breaking existing callers (adapter over current repos).
- Document/enforce dependency direction; ensure no SQL outside `storage`/`migrators`.
- Stub role-selectable entry point design behind flags (full implementation `RES-001`).

## Explicit non-goals
- No scope beyond the task objective/acceptance criteria; no new mandatory external services (PostgreSQL 18 only); no production behavior change outside this task's flag.

## Required interfaces
- `EventStore`, `EventReader`, `ProjectionStore` traits; role enum + config stub

## Data model requirements
- No new durable schema (or additive schema per referenced specification/migration chain); preserve existing tables/contracts during dual-run.

## Correctness invariants
- Behavior preservation via parity harness; no production behavior change without tests; loud failures.

## Implementation requirements
- Follow TDD: failing tests first for each behavior/invariant, then implementation; no production code without a failing test.
- Follow repository architecture (ADR-016): pure domain/contracts, SQL only in storage/migrators, role-selectable processes; preserve dashboard/wire contracts.
- Use the existing framework/modules/patterns before adding abstractions; new crates only with earned isolation per ADR-016.
- No new mandatory external dependency; embedded libs allowed (experiment-gated where specified).

## Error handling requirements
- Errors are typed and surfaced (INV-R4); never silently ignore failures, substitute empty results, or report uncommitted success. Retryability is explicit; validation bounds failures use stable problem codes.

## Concurrency requirements
- No shared mutable state introduced beyond existing runtime; tests deterministic on disposable PostgreSQL (`testkit`).

## Resource constraints
- Chunk/claim/query sizes bounded and configurable; no unbounded in-memory collection; per-role pool/queue/memory budgets respected (INV-R1, `specifications/resource-management.md`).

## Security requirements
- No PII/secrets in logs/errors; parameterized SQL only; server-owned tenant/id fields not payload-overridable; least-privilege DB roles; audit security-relevant changes (INV-I2/I3/I4).

## Migration requirements
- New schema via single versioned migration chain (ADR-017/MIG-002); no embedded DDL; behavior changes introduced behind flags/adapters with legacy path retained until parity.

## Observability requirements
- Emit metrics/spans/logs per `specifications/observability.md` (no PII); expose lag/error/queue health; readiness reflects role health.

## Test requirements
- Existing tests pass unchanged through trait adapters; dependency lint confirms no SQL outside storage/migrators; role flags parse/start.
- Unit/integration tests on disposable PostgreSQL via `testkit` where DB-backed; failure-injection tests for protocol/crash boundaries; no fabricated benchmark targets (`benchmarks/methodology.md`).

## Acceptance criteria
- EventStore/EventReader/ProjectionStore trait boundaries introduced without breaking existing callers
- Dependency direction document matches code and no SQL exists outside storage/migrators
- Role-selectable entry point design (api/worker/compaction/analytics) documented and stubbed behind flags

## Rollback strategy
Adapters additive behind traits; revert module moves independently.

## Legacy removal requirements (if any)
None yet (prepares legacy removal).

## Review requirements
- architecture: review invariants, failure/concurrency behavior, parity and rollback evidence.

## Known risks
- R-18 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).
- R-07 — see [RISK_REGISTER.md](../../RISK_REGISTER.md).

## Blocking questions
- OQ-16 — see [OPEN_QUESTIONS.md](../../OPEN_QUESTIONS.md) for owner/status.

## Evidence / references
- `docs/engineering/adr/ADR-016-repository-architecture.md`, `TASK_GRAPH.yaml` CORE-004, `SYSTEM_INVARIANTS.md`, ADR-016, ADR-014.
- Current repository state verified at HEAD `4606307`; all quantitative claims/decisions remain recommendations for owner approval.

## Implementation evidence (completed)

- **Acceptance mapping:**
  1. Storage traits — **met.** `EventStore`, `EventReader`, `ProjectionStore` added in `crates/storage/src/stores.rs` with object-safe boxed futures and adapters delegating to existing `ingestion`/`analytics` functions; existing analytics HTTP handler wired to `ProjectionStore`; storage trait tests 6/6 pass.
  2. Dependency direction / SQL confinement — **met; SQL drain integrated at `c8278b9` and Low-note fixes at `b422bb9` (approved at `75273e6`).** `docs/engineering/DEPENDENCY_DIRECTION.md` matches the actual crate graph and `scripts/check-dependencies.sh` forbids new edges. All 73 legacy production SQL sites across 26 files (`apps/openengage`: 10 files/15 sites; `crates/engine`: 16 files/58 sites) were moved into `crates/storage` repositories with no new dependency edges, preserving transaction boundaries, return types, and observable behavior. Two reviewed deltas are documented: (a) `delivery::latest_consent` keeps a deterministic `consent_id DESC` tie-break after `occurred_at DESC, recorded_at DESC` (parent import-consent query had no tie-break; deterministic improvement intentionally retained), and (b) storage helpers surface SQL errors as `StorageError::Db` (then `EngineError::Storage` in engine callers) instead of raw `EngineError::Database`, with equivalent handler/problem mapping. The unsubscribe consent insert uses `identity::insert_unsubscribe_consent` with SQL `clock_timestamp()` and schema defaults (actor `NULL`, evidence `{}`), matching the parent statement; duplicate `channels::lock_channel_limit` was removed so only `delivery::policy::lock_channel_limit` remains. `scripts/legacy-sql-allowlist.txt` is intentionally empty (comments only); `scripts/check-sql-boundaries.py` reports 0 allowlisted legacy production SQL sites across 0 files and 0 unallowlisted, so new production SQL outside `crates/storage`/`crates/migrators` fails.
  3. Role-selectable entry point stub — **met for stub scope.** `Role` (`AllInOne` default, `ServeApi`, `Worker`, `Compaction`, `Analytics`) is resolved from leading global `--role`/`--role=` (before the first positional argument/subcommand) or `OPENENGAGE_ROLE` (process env/`.env`); invalid/missing/non-UTF-8 values exit 2; subcommand `--role` flags (`user create --role owner`, `user set-role --role admin`) are preserved. `app::configure_for_role` gates app routes/middleware and worker/compaction ticks; default `all-in-one` order unchanged; role tests 14/14 pass. Full process/listener separation, per-role budgets, and role-aware readiness remain RES-001.
- **Original CORE-004 files changed:** `crates/storage/src/stores.rs`, `crates/storage/src/lib.rs`, `crates/storage/tests/storage_traits.rs`, `crates/engine/tests/storage_traits.rs`, `apps/openengage/src/config/role.rs`, `apps/openengage/src/config/mod.rs`, `apps/openengage/src/app.rs`, `apps/openengage/src/main.rs`, `apps/openengage/src/lib.rs`, `apps/openengage/src/http/handlers/analytics.rs`, `apps/openengage/tests/role_flags.rs`, `scripts/check-sql-boundaries.py`, `scripts/test_sql_boundaries.py`, `scripts/legacy-sql-allowlist.txt`, `scripts/check-dependencies.sh`, `docs/engineering/DEPENDENCY_DIRECTION.md`.
- **SQL drain follow-up files changed (`desxz/core-004-sql-drain`):**
  - Drained app files (10): `apps/openengage/src/http/auth.rs`, `apps/openengage/src/http/handlers/connectors/flows.rs`, `apps/openengage/src/http/handlers/dashboard/profiles.rs`, `apps/openengage/src/http/handlers/delivery.rs`, `apps/openengage/src/http/handlers/delivery/outbound.rs`, `apps/openengage/src/http/handlers/delivery/templates.rs`, `apps/openengage/src/http/handlers/delivery/unsubscribe.rs`, `apps/openengage/src/http/handlers/journeys.rs`, `apps/openengage/src/http/handlers/workflows.rs`, `apps/openengage/src/http/middleware/idempotency.rs`.
  - Drained engine files (16): `crates/engine/src/channels/refresh.rs`, `crates/engine/src/connectors/privacy.rs`, `crates/engine/src/connectors/snapshot.rs`, `crates/engine/src/delivery/dispatch.rs`, `crates/engine/src/delivery/dispatch/recipient.rs`, `crates/engine/src/delivery/policy.rs`, `crates/engine/src/delivery/provider_events.rs`, `crates/engine/src/import_engine/batch.rs`, `crates/engine/src/import_engine/prepare.rs`, `crates/engine/src/ingestion/records.rs`, `crates/engine/src/journeys/definitions.rs`, `crates/engine/src/journeys/scheduling.rs`, `crates/engine/src/journeys/transitions.rs`, `crates/engine/src/security/erasure_connectors.rs`, `crates/engine/src/security/vault.rs`, `crates/engine/src/segments/capture.rs`.
  - Storage repositories modified (18): `crates/storage/src/accounts.rs`, `crates/storage/src/channels.rs`, `crates/storage/src/delivery.rs`, `crates/storage/src/delivery/ledger.rs`, `crates/storage/src/delivery/outbox.rs`, `crates/storage/src/delivery/policy.rs`, `crates/storage/src/delivery/templates.rs`, `crates/storage/src/identity.rs`, `crates/storage/src/imports/job.rs`, `crates/storage/src/ingestion.rs`, `crates/storage/src/journeys/runs.rs`, `crates/storage/src/journeys/scheduling.rs`, `crates/storage/src/lib.rs`, `crates/storage/src/segments.rs`, `crates/storage/src/segments/definitions.rs`, `crates/storage/src/segments/jobs.rs`, `crates/storage/src/segments/membership.rs`, `crates/storage/src/workflows.rs`; new modules (4): `crates/storage/src/advisory.rs`, `crates/storage/src/delivery/erasure.rs`, `crates/storage/src/idempotency.rs`, `crates/storage/src/segments/capture.rs`.
  - Tests/scripts/docs: `crates/engine/tests/sql_drain_storage.rs`, `scripts/check-sql-boundaries.py`, `scripts/legacy-sql-allowlist.txt`, `docs/engineering/DEPENDENCY_DIRECTION.md`, `docs/engineering/implementation/tasks/CORE-004.md`, `docs/engineering/evidence/CORE-004.md`, `docs/engineering/IMPLEMENTATION_STATUS.md`, `docs/engineering/implementation/TASK_GRAPH.yaml`.
- **Verification:** `python3 scripts/test_sql_boundaries.py` (24 passed); `./scripts/check-dependencies.sh` (10 workspace packages, 44 reviewed duplicate versions; SQL check 0 allowlisted sites/0 files, 0 unallowlisted; self-tests 24 passed); `cargo clippy -p open-engage-storage -p open-engage-engine -p openengage --all-targets --offline -- -D warnings` passed; `cargo check -p openengage --offline` passed. DB-backed scoped tests on disposable PostgreSQL 18 (`oe-pg18-core004-drain`, port `55438`): storage lib 9 + storage_traits 6; engine lib 118; app lib 61; `sql_drain_storage` 4; engine integration tests 57 across 13 binaries (audience_lifecycle 11, channel_dispatch_matrix 6, channel_env_dispatch 1, delivery_recipient 2, delivery_recovery 10, import_recovery 1, ingest_identity 4, journey_recovery 2, privacy_connectors 4, privacy_recovery 2, storage_traits 1, template_contract 4, workflows 9); app integration tests 27 across 9 binaries (audience_http 2, channel_matrix_http 1, channels_http 5, channels_sends_http 2, dashboard_reads 2, external_consent_http 4, marketplace_http 4, profile_timeline_http 1, runtime 6) — all passed. After the review Low-note follow-up, disposable PostgreSQL 18 (`oe-pg18-core004-drain2`, port `55439`) reruns passed: `sql_drain_storage` 4 (including unsubscribe DB-clock/default assertions), storage lib 9 + `storage_traits` 6, `audience_lifecycle` 11, `privacy_connectors` 4, app lib 61; `cargo clippy` and boundary/dependency checks passed again. Full workspace suite was not rerun for the SQL drain (scoped suites only, per request); the earlier 9c508a0 workspace run was 607 passed/0 failed/2 ignored.
- **Review:** Independent read-only reviews found issues; post-commit review of `dc6c49f` flagged High `--role` CLI collision with `user create/set-role` and Medium SQL checker bypasses (unchecked macros, per-import counting, `extern crate` alias). Both fixed in follow-up with regression tests (role tests 14/14, checker self-tests 24/24, legacy baseline then 73 sites/26 files). Low finding (middleware omission/tick registration asserted only by inspection) remains a documented test-coverage limitation. Final commit `9c508a0` approved by independent re-review (non-blocking Low: conservative overcounts in rare mixed prelude/wildcard combinations). Independent review **approved** SQL drain commit `75273e6` with four Low notes: unsubscribe DB-clock/default semantics (fixed via `identity::insert_unsubscribe_consent` and focused test), import consent deterministic tie-break (documented intentional improvement), duplicate `channels::lock_channel_limit` (removed), and SQLx->`StorageError`->`EngineError::Storage` variant wording (documented equivalent mapping). The SQL-drain follow-up was integrated onto the goal branch (`c8278b9`, Low-note fixes `b422bb9`) and the graph status is `completed`. Full evidence and review record: `docs/engineering/evidence/CORE-004.md`.

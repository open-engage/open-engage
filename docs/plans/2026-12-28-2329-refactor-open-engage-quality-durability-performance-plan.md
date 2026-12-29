---
title: "Open-Engage quality, durability and performance refactor - Plan"
type: refactor
date: 2026-12-28
artifact_contract: ce-unified-plan/v1
product_contract_source: ce-plan-bootstrap
execution: code
---

# Open-Engage quality, durability and performance refactor - Plan

**Start with U1, then U2 and U3.** Establish trustworthy tests and measurements, prove one small extraction in imports, then apply the pattern across the other domains. Each unit below has an owner, prerequisites and a proof of completion. A future agent can take one unit without owning the whole rewrite.

## Goal Capsule

**Objective.** An engineer can change a mapping, delivery rule, journey node or profile action in one identifiable place, demonstrate recovery after interruption, and show what the change cost under load. Operators can distinguish pending work, genuine empty results and failures.

**Means.** Keep the modular Rust application. Extract cohesive operations behind the current entry points, then change behavior in separately reviewable patches (KTD1–KTD5).

**Authority.** Follow the current user request, then the product invariants below and the applicable specs. Spec 08 governs runtime packaging. Use the checked-out code to establish actual behavior. Record discrepancies with a failing example and intended outcome before changing them. Preserve work already in the checkout, including untracked files.

**Execution.** Multiple small PRs. The assigned agent finishes its unit through verification. The integrating maintainer owns shared interfaces, migration ordering, release evidence and deployment. Stop the affected unit if it would alter public behavior, erase data, change consent semantics or risk a duplicate external send without a documented resolution. Independent units may continue.

## Product Contract

### Problem frame

The working tree based on `88e5187` already includes dashboard and runtime changes. Counts below include these changes and inline tests. Of 155 source and test files scanned, **16 exceed 1,000 lines**. Recount at the start of execution. The scan covers Rust, TS/TSX, JS/MJS, Kotlin and Swift in `crates`, `sdks`, `apps/openengage/src`, `apps/openengage/tests` and `apps/openengage/resources/js`, excluding dependency and build trees.

| File group | Current lines by file | Responsibility to separate |
|---|---|---|
| `crates/engine/src/` | `import_engine.rs` 6,471 · `import_presets.rs` 1,043 | Mapping language, row transformation, files, worker, parity, embedded YAML |
| Same | `delivery.rs` 3,711 · `security.rs` 2,545 | Template execution, transport, policy, audit, sessions and privacy |
| Same | `ingestion.rs` 2,041 · `journeys.rs` 1,971 · `identity.rs` 1,798 · `segments.rs` 1,616 | Parsing, decisions, state transitions, database orchestration, inline tests |
| `crates/storage/src/` | `security.rs` 1,967 · `delivery.rs` 1,708 · `imports.rs` 1,641 · `segments.rs` 1,271 · `journeys.rs` 1,066 | SQL for independent aggregates, claim and completion rules |
| `apps/openengage/src/http/handlers/` | `delivery.rs` 2,208 · `dashboard.rs` 1,592 | Transport, SQL, policy and presentation |
| `apps/openengage/resources/js/pages/Dashboard/` | `ProfileDetail.tsx` 1,225 | Page composition, action forms, mutations and export polling |

Three examples drive the order. `process_job` decodes an ordinary record twice. `process_event_signal` selects 200 global waiting runs before filtering for the affected user. `TestDb::empty` permits an early return without a database URL. A green test count alone cannot demonstrate recovery or fairness.

### Requirements

- R1. Each changed behavior has one named owner, a narrow entry point and independently testable decisions. Account for all 16 files. Moving tests alone does not satisfy this requirement.
- R2. Preserve public routes, status codes, error fields, wire names, message IDs, import fingerprints, profile privacy, SDK APIs, dashboard navigation and existing shadcn primitives.
- R3. After a crash, every claimed item has a defined recovery path. Stale workers cannot commit. Accepted work remains durable and externally ambiguous sends are never blindly retried.
- R4. Make configuration, dependencies, transaction scope, failure classification and retry ownership visible at the call site.
- R5. Demonstrate speed and memory results on reproducible workloads. Preserve exact outputs, ordering and loss guarantees during optimization.
- R6. A new contributor can run reliable checks locally and in CI and identify the owner, test and rollback path for every changed operation.

### Assumptions and boundaries

Retain one organization, one Laravel Rust application, PostgreSQL 18, the existing Rust workspace, Inertia/React and the four SDKs. No microservice split, replacement queue, ORM rewrite, new design system, public API redesign or blanket dependency upgrade. File budgets and relative performance thresholds below are proposed engineering defaults. Spec release gates remain independent.

## Planning Contract

### High-level technical design

```text
HTTP / Inertia / CLI / worker tick
    → parse, authenticate, authorize, construct command
    → engine operation → pure decisions in the feature or domain
                       → storage transaction → PostgreSQL state + durable work
    → response mapper or worker outcome

claim + commit → policy check → external adapter → fenced result transaction
                                                      → ledger + follow-up work
```

| Owner | Owns | Boundary enforced during review |
|---|---|---|
| `apps/openengage` | Composition, environment, auth, HTTP, CLI, scheduling, page props | No new embedded SQL or business transitions. Simple reads may call typed storage queries directly. |
| `crates/contracts` | Public payloads, errors, OpenAPI | Isolate the existing environment-backed `Config` as described in U5. Keep framework types outside wire contracts. |
| `crates/domain` | Shared deterministic values and invariants | No database, filesystem, network, implicit clock or framework. Keep single-feature logic private to that feature. |
| `crates/engine` | Use cases, transaction boundaries, policy and retry decisions | No HTTP response construction. Pass typed input and only the required collaborators. |
| `crates/storage` | SQL, row conversion, guarded updates, reusable transaction operations | Return typed rows and affected-row outcomes. Never send network requests or implicitly acquire a second connection inside a transaction. |
| `crates/connectors` | Provider protocol and transport | Classify provider outcomes. The engine decides what to retry. |
| `crates/testkit` | Disposable databases, fixtures and test utilities | Test-only dependency for application and engine. No production import of test helpers. |

### Key technical decisions

- KTD1. **Split by reason to change.** Keep `feature.rs` as the small public facade and place private child modules in `feature/`. Use explicit re-exports, private by default, then `pub(super)` or `pub(crate)` as needed. Move one operation with its tests at a time. Keep SQL beside its row types. Avoid catch-all `utils`, `manager`, `common` and `services` dumping grounds.
- KTD2. **Keep abstractions proportional.** Use plain functions for deterministic work, concrete SQLx queries for database access, and narrow traits for external side effects that need substitution. Follow `ChannelAdapter` and `tick_with_adapters`. Extract shared code when two callers share an invariant and failure behavior. Similar syntax alone is insufficient. Document the consumer and cost of any new crate, package or service.
- KTD3. **Make failure meaningful.** Model invalid input, conflict, missing data, lost ownership, temporary dependency failure, permanent refusal and uncertain dispatch separately where relevant. Preserve underlying errors internally and map once to stable public codes. Default an absent optional value only when the contract permits it. Propagate failed queries. Record bounded metrics and sanitized diagnostics without identifiers, payloads or secrets in labels.
- KTD4. **Protect transaction boundaries.** A use case owns commit and rollback. Pass its connection into all writes that must agree. Claim work in a short transaction, verify lease token and expiry on every guarded write, and treat zero affected rows as a lost claim. Keep provider calls outside transactions. Keep domain-specific state machines separate even if they share lease mechanics.
- KTD5. **Use review thresholds.** Aim for 200–500 production lines per cohesive module. Review files above 600 lines, functions above 80 lines and operations with more than five independent inputs. Group parameters by lifecycle and ownership. Require a rationale for any new or remaining production file over 1,000 lines. Exclude generated artifacts and data fixtures from the budget. A split that increases public surface or obscures one atomic operation needs redesign.

### Agent working agreement

1. Claim one U-ID and its write paths. Check prerequisites against the current branch and coordinate shared edits. Never reset another agent's work. Record starting revision, local changes and relevant baseline failures.
2. Trace one real request or tick to durable state. List callers, external effects, transaction owner and failure cases. Add characterization tests first. For a known defect, add a separate regression case that fails on the old path.
3. Separate mechanical extraction, behavior fixes and performance work into distinct reviewable changes. Preserve existing public imports until all consumers migrate. Delete obsolete paths and temporary adapters after checking all consumers.
4. The integrator serializes edits to workspace manifests and locks, shared types, `app.rs`, route registries, shared UI clients, OpenAPI and migrations. A unit needing one of these paths claims it explicitly. Do not mix unrelated formatting with code movement.
5. Hand off the U-ID, touched paths, ownership change, contracts retained or changed, commands and results, database-test evidence, before/after measurements, unresolved risks and rollback instructions. Record progress in the PR or task tracker. This file remains the design reference.

## Implementation Units

Each row is a PR group. **Waits on** means the listed groups must merge before starting. Siblings may run concurrently on disjoint paths. No deployment is required to begin a group. Schema-dependent changes follow the rollout rules below. A large group can ship in smaller ordered PRs under its original ID.

| Unit | Outcome | Primary paths | Waits on |
|---|---|---|---|
| U1 | Trustworthy checks | `crates/testkit`, CI, `scripts/` | — |
| U2 | Baseline and load harness | `bench/v0.1/` | U1 |
| U3 | Reference extraction | `engine/src/import_engine.rs`, presets | U1 |
| U4 | Import execution and recovery | `engine/src/import_engine/`, `storage/src/imports.rs` | U2, U3, U5 |
| U5 | Runtime dependencies and errors | `contracts`, `services.rs`, `engine/src/lib.rs` | U1 |
| U6 | Send and webhook recovery | `engine/src/delivery.rs`, `storage/src/delivery.rs` | U2, U5 |
| U7 | Templates, adapters and delivery API | `delivery/` modules, delivery handlers | U6 |
| U8 | Journey execution and fairness | `journeys.rs` in engine and storage | U2, U5, U6 |
| U9 | Identity and ingest boundaries | `identity.rs`, `ingestion.rs` | U2, U5 |
| U10 | Audience evaluation and expiry | `segments.rs` in engine and storage | U2, U9 |
| U11 | Privacy and audit operations | `security.rs` in engine and storage | U5, U9 |
| U12 | Dashboard reads | `handlers/dashboard.rs`, storage read models | U2, U5 |
| U13 | Profile actions and async UI | `ProfileDetail.tsx`, feature components | U12 |
| U14 | API and SDK parity | `crates/contracts`, `sdks/` | U5, U7, U9 |
| U15 | Integrated release evidence | `docs/audit/`, runtime and workflow suites | U4, U8, U10, U11, U13, U14 |

Paths below use `engine/` and `storage/` for `crates/engine/` and `crates/storage/`, `app/` for `apps/openengage/` and `js/` for `apps/openengage/resources/js/`. New test paths are proposed alongside existing suites.

### U1. Make the test gate trustworthy

**Owner** Test infrastructure agent · R1, R6

In `crates/testkit/src/lib.rs`, `scripts/check-quality.sh` and the repository CI entry point, distinguish quick local checks from a required database suite. Fail the required lane before tests when `OPENENGAGE_TEST_DATABASE_URL` is absent, unreachable or cannot create disposable databases. Prove an actual migrated query ran. Surface cleanup errors without masking the original failure. Replace aborting test fixtures and ignored setup writes as each module moves.

**Proof.** Add fixture lifecycle checks in `crates/testkit/tests/lifecycle.rs` and retain `app/tests/runtime.rs`. Exercise missing configuration, failed setup and cleanup, two isolated databases, fresh migration and repeat upgrade. Capture file sizes and normal versus development dependency edges using Cargo metadata. Report regressions against the starting tree. Keep existing formatting debt separately visible.

### U2. Establish comparable measurements

**Owner** Performance agent · R5, R6

Create `bench/v0.1/README.md`, deterministic seed fixtures and a smoke runner under `bench/v0.1/`. Use the existing metrics in `app/src/metrics.rs`. Cover each hot path in the verification table. Capture queue depth and oldest age, database calls per operation, lock time, peak RSS, throughput, p50/p95/p99 and error totals. Compare acknowledged IDs with persisted IDs.

**Proof.** Add `bench/v0.1/tests/smoke` with a repeated seed, empty fixture, known duplicate, injected provider delay and a deliberately missing record. Reject results on incorrect totals. Publish the initial result with revision, seed, hardware and PostgreSQL configuration before optimization.

### U3. Establish the reference module layout in imports

**Owner** Import language agent · R1, R2, R4

Keep `engine/src/import_engine.rs` as the facade. Extract `mapping/` for parsing and validation, `transform.rs`, `scanner.rs`, `redaction.rs` and `prepare.rs` under `engine/src/import_engine/`. Split `validate_mapping` by validation concern while preserving error ordering and paths. Move the data in `engine/src/import_presets.rs` to named YAML resources embedded at compile time. Preserve exact preset bytes and names. Leave the worker transaction intact.

**Proof.** In `engine/tests/import_mapping.rs` compare valid and invalid fixtures, ordered field errors, quoted multiline records, truncated UTF-8, oversized records, redaction and fingerprint stability. Verify all presets against the original bytes. Review this extraction before replicating the convention elsewhere.

### U4. Make imports resumable and bounded

**Owner** Import runtime agent · R1–R5

Split `process_job`, `flush_batch` and `compute_parity` into `worker.rs`, `batch.rs`, `checkpoint.rs` and `parity.rs` under `engine/src/import_engine/`. Split `storage/src/imports.rs` into job, file, error and checkpoint queries. Decode once per ordinary record and retain only the data needed for mapping or redacted error output. Separate immutable run options, file progress and batch counters. Bound any blocking file work and preserve input order.

Audit `claim_import_job` and all recovery callers. Reclaim expired processing jobs from the last committed checkpoint. Commit row effects, counters, errors, checkpoint and lease validation together. Keep dry-run writes separate from real domain writes. Coordinate terminal queue and import status. Preserve pause, cancel, purge and parity behavior. Measure long healthy batches against the 60-second worker heartbeat.

**Proof.** `engine/tests/import_recovery.rs` covers exact batch-size EOF, corrupt rows, dry-run parity, cancel during flush, failure between writes and commit, restart after commit, two claimants and exhausted retries. Assert no duplicate side effects, no missing rows and matching counters. Compare decode calls, rows/sec, RSS and worker delays to U2.

### U5. Make dependencies, configuration and errors explicit

**Owner** Runtime agent · R1, R2, R4, R6

Map normal, build and test dependencies in `Cargo.toml` and member manifests. Trace `crates/contracts/src/lib.rs` configuration through `app/src/services.rs`, `app/src/app.rs`, `app/src/console/mod.rs` and `engine/src/lib.rs`. Keep environment parsing at composition boundaries. Preserve CLI database-only startup, URL precedence, secret validation and lazy initialization retries. Introduce feature-specific settings where they remove unrelated dependencies. Migrate callers incrementally with their owning units.

Preserve error causes through engine and storage conversions. Define consistent boundary mapping in `app/src/http/handlers/common.rs`. Separate configuration failures from retryable database failures. Add dependency checks for new cycles, forbidden imports, leaked test helpers and duplicate package versions requiring review. Remove dependencies only after checking features, generated builds and test targets.

**Proof.** `app/tests/configuration.rs` and `app/tests/runtime.rs` cover missing and malformed values, documented defaults, retry after failed initialization, CLI bootstrap and sanitized errors. Compare normal dependency edges and clean build timings with U1. No secrets in diagnostics.

### U6. Establish safe send and webhook recovery

**Owner** Delivery runtime agent · R2–R5

Extract `policy.rs`, `dispatch.rs`, `recovery.rs` and `webhooks.rs` under `engine/src/delivery/`. Split `storage/src/delivery.rs` into ledger, job, policy and outbox queries. Trace `claim_jobs`, `reconcile_stale_sending` and `recover_webhooks` together. The stale-send query excludes processing jobs regardless of expiry. Verify actual reachability before changing recovery.

| Durable evidence after interruption | Required decision |
|---|---|
| Valid lease | Leave the current owner alone |
| Expired claim, dispatch definitely never started | Recheck current consent, suppression, limits and retry budget before another attempt |
| Provider acceptance recorded | Reconcile the ledger and queue without dispatching again |
| Dispatch may have occurred, acknowledgement missing | Use provider reconciliation or a documented operator-visible unresolved outcome. Absence of a provider ID alone proves nothing. |
| Attempts exhausted | Persist the terminal outcome and reason on all related records |

Keep the ledger and job transition atomic. Preserve webhook-specific backoff and replay rules. If the current schema cannot distinguish outcomes, deliver a separately reviewed additive migration with compatibility tests before enabling the new transition.

**Proof.** Use `tick_with_adapters` in `engine/tests/delivery_recovery.rs`. Crash after claim, during transport, after acceptance and before final commit. Race old and new owners, deny consent mid-queue and deliver repeated callbacks. Count actual fake-provider acceptances, ledger rows and queued work. Zero duplicate logical sends.

### U7. Separate templates, transport and delivery endpoints

**Owner** Delivery API agent · R1, R2, R4

Move parsing, validation and rendering into `engine/src/delivery/template/` with shared syntax rules. Isolate channel adaptation and provider feedback using the existing `crates/connectors/src/` modules. Split `app/src/http/handlers/delivery.rs` into templates, sends, destinations, outbound logs and provider callbacks. Keep registration in one place. Replace duplicated request shaping only where API and dashboard projections expose the same fields.

**Proof.** Add `engine/tests/template_contract.rs` and `app/tests/delivery_contract.rs`. Cover escaping, invalid filters, rendering limits, duplicate callbacks, out-of-order delivery, retry headers, one-time secret disclosure and replay permissions. Compare body, status and headers with the pre-split samples.

### U8. Make journey transitions explicit and fair

**Owner** Journey agent · R1–R5

Split `engine/src/journeys.rs` around definition validation, pure node decisions, signal dispatch, transitions and scheduling. Split `storage/src/journeys.rs` around runs, signals and waiters. Replace string-prefix control flow with typed outcomes. Propagate errors from signal completion and waiting-run exit checks. Consolidate the two `journey_message_id` implementations behind a shared deterministic function with unchanged output and caller-specific wrappers.

Filter by user in SQL before applying the limit in `process_event_signal`. Give the periodic first-100 scan durable, fair traversal. Replace the full list of member IDs in `process_scheduled_signal` with bounded pages that preserve the audience at trigger time. Persist progress and deduplicate by schedule occurrence and user so a retry cannot start an extra run. Confirm re-entry semantics before changing the key.

**Proof.** `engine/tests/journey_recovery.rs` covers a target beyond 200 global waiters, an eligible exit after 100 unchanged rows, simultaneous exit and timer, expired signal lease, membership changes between pages, crash and replay. Verify stable IDs, one transition per claim and bounded memory.

### U9. Separate ingestion from identity decisions

**Owner** Ingestion agent · R1–R5

Split `engine/src/ingestion.rs` into parsing, admission, single-record application and batch reporting. Split `engine/src/identity.rs` into resolution, merge and unmerge. Move query construction to `storage/src/ingestion.rs` and `storage/src/identity.rs`. Share record application where single and batch semantics agree. Preserve differences in duplicate responses. Keep dedupe, identity effects, event, signals and dirty work in their existing atomic scope. Preserve per-record failure isolation.

**Proof.** `engine/tests/ingest_identity.rs` covers two concurrent copies of a message, partial batch rejection, blocked identifiers, conflicting matches, merge reversal and failure after dedupe. Compare acknowledgement totals, persisted IDs and signal counts. Check query counts and commit sizes before changing batching.

### U10. Meet rolling-window freshness without full rescans

**Owner** Audience agent · R1–R5

Split `engine/src/segments.rs` into rule validation, evaluation, reconciliation and CSV operations. Split `storage/src/segments.rs` around evaluation inputs, membership, dirty work, runs and exports. Preserve the existing shared evaluator, streaming export and atomic membership updates.

At 50 profiles per one-second tick, a million-profile sweep takes roughly 20,000 ticks. The 60-second absence target cannot depend on a full pass. First measure expiry lag. Prototype indexed next-expiry work per affected profile and rule version. Recompute due times on event arrival, rule edits and reconciliation. Discard stale versions, coalesce work and retain a bounded repair sweep. Include nonmembers, late events and changes in both directions. Estimate extra writes and index size before adopting the design.

**Proof.** `engine/tests/segment_expiry.rs` and `engine/tests/workflows.rs` compare incremental results with a full evaluation at fixed window boundaries. Cover no subsequent events, late arrival, deleted profiles, interrupted backfill and a rule edit during expiry. Validate exact totals and worst-case lag under PERF-003.

### U11. Isolate privacy, audit and account lifecycles

**Owner** Privacy agent · R1–R4

Separate `engine/src/security.rs` and `storage/src/security.rs` into vault access, sessions, audit, erasure steps, retention and DSAR export. Retain stored formats, key handling and audit ordering. Route account changes through `engine/src/accounts.rs` from both CLI and owner console. Verify which actions require an audit entry in the same transaction. Use resumable, idempotent steps where work spans databases or files.

**Proof.** `engine/tests/privacy_recovery.rs` and `app/tests/owner_contract.rs` cover interruption after each erasure stage, ledger replay, missing keys, retention retry, expired downloads, concurrent last-owner changes and inaccessible owner actions. Verify audit continuity on disposable data. Never rewrite historical entries to make a check pass.

### U12. Give dashboard reads explicit failure behavior

**Owner** Dashboard backend agent · R1, R2, R4, R5

Split `app/src/http/handlers/dashboard.rs` into overview, profiles, audience, journeys, operations and governance page handlers. Introduce typed projections in `storage/src/dashboard/` for queries currently embedded in handlers. Start with `count_by_status`, `profiles_index` and `usage_index`. Distinguish empty results from failed reads. Fail required reads visibly and mark optional widgets unavailable. Keep permission checks and read-only projections explicit. Preserve pagination and the existing Inertia component names.

**Proof.** `app/tests/dashboard_reads.rs` compares populated and empty pages, query failure, unauthenticated access, role restrictions and pagination boundaries. Measure list queries for one and 50 records. Query count must stay bounded independently of displayed rows. Confirm no changes to unrelated page props.

### U13. Extract reusable profile actions and cancellable UI work

**Owner** Dashboard frontend agent · R1, R2, R4, R5

Keep `js/pages/Dashboard/ProfileDetail.tsx` responsible for page composition. Move timeline, identity actions, consent, suppression, erasure and DSAR into `js/components/profiles/`. Each dialog owns its draft and validation errors. Use `js/lib/api.ts` for transport and the existing confirmation component. Share polling or mutation lifecycle code only after comparing a second caller such as `SegmentDetail.tsx`. Cancel stale work on close, navigation or profile change. Preserve lazy page loading and `js/components/ui/`.

**Proof.** Add `js/components/profiles/actions.test.ts` for form state and stale responses. The current `app/vitest.config.ts` discovers node-based `*.test.ts` files. Add real browser scenarios under `tests/e2e/profiles/` for keyboard focus, mobile layout, failed submit, double click, profile switch and delayed export. Verify no response from the previous profile appears, no duplicate mutation occurs and login does not fetch profile chunks.

### U14. Align contracts and manage SDK dependencies

**Owner** Contract and SDK agent · R2, R4, R6

Inventory registered routes against `crates/contracts/openapi.json` and spec 01. Prioritize generic response placeholders on changed endpoints. Establish a single fixture set in `crates/contracts/fixtures/` for receipts, error codes, scope names and timestamps. Exercise it through the existing language-native tests. Keep queue persistence and retry scheduling platform-specific. Review Cargo features, npm locks, Android Gradle dependencies and Swift package dependencies separately from behavioral changes.

**Proof.** `crates/contracts/tests/wire.rs`, `sdks/server-rust/tests/client.rs`, `sdks/web-js/test/sdk.test.mjs`, `sdks/ios/Tests/OpenEngageSDKTests/OpenEngageSDKTests.swift` and `sdks/android/src/test/java/com/openengage/sdk/QueueStoreTest.kt` cover partial acceptance, invalid totals, duplicates, stable retry IDs and redaction. Verify persistent queues across restart on supported mobile devices. Record any device coverage gaps.

### U15. Verify the integrated system and remove leftovers

**Owner** Integrating maintainer · R1–R6

Repeat the U1 inventory and U2 workloads against the integrated revision. Remove abandoned alternatives, unused aliases, obsolete feature toggles and unused dependencies after checking CLI, framework registration and dynamic imports. Update `docs/audit/RUNTIME-AND-DATA-FLOWS.md`, the affected specs, task notes and README. Document surviving size exceptions with owner and reason.

**Proof.** Extend `app/tests/runtime.rs` and `engine/tests/workflows.rs` with an end-to-end journey from accepted event through audience membership and a fake delivery, then suppression, worker restart and audit verification. Exercise fresh install, upgrade with queued work, rollback to the compatible build and restore on disposable data. Attach the release evidence below.

## Verification Contract

### Review and CI

| Scope | Required evidence |
|---|---|
| Rust | `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo build --workspace`, `cargo test --workspace`. Set `OPENENGAGE_TEST_DATABASE_URL` to an isolated PostgreSQL 18 maintenance database with create/drop privileges. Require U1's database proof. |
| Dependency management | Compare `cargo metadata --format-version 1 --locked`, `cargo tree -d` and `cargo tree -e normal` before and after. Include reasons for new dependencies and all lockfile changes. Check `npm ci` from `apps/openengage/`. |
| Dashboard | In `apps/openengage/` run `npm run types:check`, `npm run test:unit`, `npm run build`, `./node_modules/.bin/vp check --no-fmt` and `./node_modules/.bin/vp fmt --check` on changed files. Also report `npm run check` separately until pre-existing formatting failures are resolved. Include browser evidence for affected flows. |
| SDKs | Run `npm test` in `sdks/web-js`, `swift test` in `sdks/ios`, `gradle testDebugUnitTest assembleDebug lintDebug` in `sdks/android` and the workspace Rust suite. Require relevant SDK lanes for every wire change. |
| Release candidate | Run the optimized build, production asset build, real migration CLI, service probes, restore drill and applicable spec 06 release workloads. No repository-wide `release:validate` script exists in this baseline. Report missing evidence explicitly. |

### Performance acceptance

Use identical optimized builds, data distributions, load, pool size and hardware. Alternate baseline and candidate. Warm up, then compare medians of at least five smoke runs. Recheck noisy results. Investigate a repeatable regression over 10% in p95 latency, throughput or peak RSS before merging. For a speed claim, show at least a 15% improvement on the named metric or demonstrate removal of a scaling cost with the same output at two dataset sizes. These proposed review thresholds do not waive absolute release targets.

| Workload | Fast regression check | Absolute target from `docs/specs/06-test-strategy.md` |
|---|---|---|
| Ingest and reads | Mixed batches, repeated IDs, profile directory at two page sizes | PERF-001/002/012. At 1M profiles, ingest acknowledgement p95 ≤150 ms and p99 ≤300 ms, zero loss and 5xx, profile GET p95 ≤50 ms. |
| Segments | Compare draft, exact and incremental results at 501 and 10,000 profiles | PERF-003. At 1M profiles and 100 rules, event-to-membership p95 ≤5 s and worst window expiry ≤60 s. |
| Journeys and delivery | Mocks, contended claims, timer backlog, interrupted send | PERF-004–008. Gate p95 ≤100 ms, event/exit wait p95 ≤5 s, timer and first attempt p95 ≤30 s, zero duplicate logical sends across 50 chaos runs. |
| Import | Identical CSV and NDJSON files with multiline and invalid records | MIG-012. One million NDJSON rows with peak RSS below 512 MB and balanced counters. |
| Recovery | Restart with expired claims and queued work | PERF-009–011. Restore canary and audit pass, RPO ≤5 min, report RTO and soak results. |

Use the full conditions in spec 06 §9 for release decisions. Smoke results alone establish local regressions. Keep test artifacts free of customer data and credentials.

## Rollout and rollback

- Ship pure extraction first. For a code-only regression, revert the affected change and rerun its characterization suite.
- For new durable state, add a forward migration under `app/database/migrations/` and keep `crates/migrators/src/lib.rs` and `docs/specs/02-database-schema.sql` aligned. Test fresh, upgrade and repeat paths. Verify the old reader tolerates new records before switching writers. Backfill in restartable batches. Remove old state in a later release after rollback evidence.
- Compare new read-only decisions against the old path on synthetic inputs. Never double-dispatch providers, apply erasure twice for comparison or replay historical work automatically. On divergence pause the affected worker, retain evidence, reconcile outstanding claims and resume only from a known checkpoint.
- Track oldest pending work, expired claims, terminal failures, worker heartbeat age, database saturation and retry counts per job kind. A healthy process alone cannot demonstrate progress.

## Definition of Done

**For each unit** the owning agent provides a minimal diff, failure-first evidence, passing relevant checks, measured impact, an updated contract where needed and a tested rollback path. Every changed mutation has a known commit point and retry owner. No unexplained ignored results, unused dependencies, abandoned experiments or temporary copies remain.

**For the program** the maintainer accounts for all 16 oversized files, compares dependency edges and public surface against U1, verifies the integrated flow and publishes measured results with outstanding gaps. Separate structural completion from release qualification. Unrun release gates stay open.

## Sources

- [Runtime and data flow review](../audit/RUNTIME-AND-DATA-FLOWS.md) and [owner workflow review](../audit/DASHBOARD-OWNER-PARITY.md)
- [Runtime migration](../specs/08-laravel-rust-migration.md), [scope and conventions](../specs/00-SPEC-INDEX.md) and [task inventory](../cards/README.md)
- [HTTP contracts](../specs/01-api-contracts.md), [schema](../specs/02-database-schema.sql), [imports](../specs/03-migration-and-import.md), [reliability](../specs/04-security-and-reliability.md), [UI and SDKs](../specs/05-ui-ux-and-sdks.md) and [test strategy](../specs/06-test-strategy.md)


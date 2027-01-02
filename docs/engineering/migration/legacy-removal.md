# Legacy removal

Status: **Historical removal blueprint; current checklist is authoritative**. Updated: 2027-01-02.
Repository state: HEAD `4606307`.
Tasks: `LEG-001`..`LEG-004` (M12); dependencies `PROD-003`, `MIG-002`, `STO-005`, `ANA-003`,
`SEG-006`, `WF-002`, `INT-003`, `DUR-*`; decisions ADR-017, ADR-022; matrix
`FEATURE_PARITY_MATRIX.md`.

This blueprint assumed a customer compatibility window and a future removal phase. OQ-14
is resolved for the first public release: no external users exist, and obsolete code can be
removed after callers are updated and development data is handled safely. Actual removals,
remaining paths, and verified evidence live in the
[pre-release checklist](../PRE_RELEASE_REFACTOR_CHECKLIST.md); do not use the old timing
gates below as current release policy.

## 1. Preconditions (all must hold before any LEG task starts)

| Precondition | Evidence | Gate |
| --- | --- | --- |
| Feature parity | F1–F16 acceptance passes on the new path (`PROD-003`), including dashboard unchanged (`PROD-002`) | `PROD-003` signed off |
| Shadow agreement | Legacy vs new shadow/differential comparisons on production-shaped fixtures show no unexplained divergence; tolerances documented | `BASE-002` oracles + per-capability shadow reports |
| Cutover exercised | All capabilities have run `New` in production-like validation for the agreed window; `OQ-14` compatibility window satisfied | Telemetry (`OBS-001`) shows no `Legacy` mode traffic/writers for the window |
| Rollback exercised | Per-capability flag rollback and the restore/PITR drill (`EXP-008`/`LIFE-004`) passed; operator notes validated on a populated DB | `rollback-strategy.md` drill record |
| No legacy writers / drain | Each legacy queue has zero enabled writers and is empty or explicitly policy-expired; ambiguous external outcomes are resolved/manual, never blind-retried | Drain verification artifact per queue |
| Data safety | Backfill verified (`STO-005`), retention/erasure policies applied (`LIFE-002`/`LIFE-003`), source rows only expired per policy with hold released | Verification artifacts + owner retention decision `OQ-02` |
| Schema discipline | New schema additions already went through expand/contract and the single migration chain (`MIG-002`); deprecation window for drops passed | Migration history + catalog parity test |
| Backup/PITR | Current backup exists and a restore drill with the new state (blocks/manifests/outbox/ledger) passes; keys kept outside backups | `LIFE-004` evidence, `R-24` closed only by drill evidence |
| Owner/architecture sign-off | Removal list and deprecation window approved; pending owner questions affecting removal (`OQ-13` expiry, `OQ-14` window) resolved | Recorded decision |

If any precondition is missing, keep the legacy path (dormant) and postpone removal. There
is no timer-based automatic deletion of legacy code/tables.

## 2. Ordered removal list

Default order (LEG-004 is strictly last; the others follow the dependency chain and can be
parallelised only when they touch disjoint files/tables and the shared-helper check below
passes):

| Order | Task | What is removed | Why this order | Point of no return |
| ---: | --- | --- | --- | --- |
| 0 | Preconditions | Nothing removed; flags on `New`, queues drained, evidence frozen | Must exist before any deletion | — |
| 1 | `LEG-001` — legacy row event read paths + trigger rollup | Legacy analytics/dashboard/profile-timeline read queries over expired row partitions; residual `analytics.event_volume_hourly` trigger objects/dependencies after `ANA-003`; old partitions only after retention/backfill evidence | Reads already switched to `STO-004`/`ANA-004`; removes duplication and lets legacy read rollback retire before table drops | After legacy read queries/triggers removed: rollback to legacy reads impossible; hybrid reader/blocks remain and still serve data. Dropped partitions are gone (restore/PITR only) |
| 2 | `LEG-002` — legacy per-subsystem queues/workers | Legacy in-process worker ticks (`segments`, `journeys`, `delivery`, `security`, `import_engine`, `connectors`) and readiness beats in `apps/openengage/src/app.rs`; legacy claim/worker code in `crates/engine/src/*` and `crates/storage/src/*`; obsolete queue tables/columns after deprecation (`delivery.jobs`, `outbound_webhook_events`, `connector_deliveries`, legacy `journeys.journey_signals`/waiter claims, `segments.segment_dirty_users`, `identity.deletion_request_steps` if moved, legacy `app.import_jobs` lease path) | Requires all consumer adapters (`DUR-001`..`DUR-005`, `WF-002`, `INT-002`/`INT-003`) and full drain; removing the last legacy execution path simplifies the remaining removals | After workers/queues dropped and drained: legacy in-flight work cannot be resumed; unified runtime/ledger owns execution; queue history/drop is irreversible (restore/PITR only) |
| 3 | `LEG-003` — legacy segment evaluator | `crates/engine/src/segments/evaluation.rs` (legacy evaluator) and legacy-specific evaluation/membership helpers; legacy membership tables after `SEG-005` backfill verification; archived differential oracle moved to documented archive path (fixtures kept for planner tests under new names or archived) | Requires `SEG-006` shadow agreement + one release cycle; removing after queues/workers means only planner code remains | After evaluator/membership tables dropped: cannot evaluate with legacy semantics or read legacy membership tables; new membership storage/planner owns semantics (restore/PITR only for dropped data) |
| 4 | `LEG-004` — embedded DDL bridge + obsolete legacy tables | `crates/migrators/src/lib.rs` `include_str!`/embedded DDL bridge and upgrade shims; framework migrations that only execute embedded DDL; `docs/specs/02-database-schema.sql` reference/embedding (archive/remove per docs policy); residual handwritten `schema_ready` probes; obsolete legacy tables/columns/functions identified by prior removals via ordered drop migrations; CI guard against reintroduction | Depends on `MIG-002`, `STO-005`, `LEG-001`..`LEG-003`; cleans whatever earlier removals deferred behind deprecation windows | After bridge removed, old migration paths cannot recreate schema; after obsolete tables dropped, only current chain/fresh-install parity remains (restore/PITR for old data if policy requires) |

### 2.1 Detailed checklists (what must not be removed)

| Task | Removed / changed | Explicitly retained |
| --- | --- | --- |
| `LEG-001` | Legacy read functions/queries scanning expired `events.events` partitions for analytics/profile timelines where replaced by `STO-004`/`ANA-004`; residual trigger objects and trigger-maintained rollup dependencies; expired partitions per lifecycle | Canonical hot row log/dedupe (`STO-001`/`ING-002`), blocks/manifests (`STO-002`), new projections (`ANA-002`/`ANA-004`), audit/erasure state; partition expiry runs via lifecycle (`STO-007`/`LIFE-002`), not ad-hoc |
| `LEG-002` | Legacy worker ticks/registration/readiness beats; legacy claim loops (`FOR UPDATE`/lease variants) and bridge code; obsolete queue tables/columns/functions after drain + deprecation | Canonical domain/source-of-truth tables still owning state (send ledger history, journey definitions/runs, privacy requests/audit, profiles, segments definitions/snapshots, imports records) unless explicitly replaced and retention-compliant; unified outbox/task queue/ledger and timers (`DUR-001`/`INT-001`) |
| `LEG-003` | Legacy evaluator module/code paths, legacy-specific SQL/helpers/routes fallbacks/tests only used by legacy evaluator; legacy membership tables only after backfill verified | Rule AST versioning and preview/count semantics (unchanged contract), planner strategies and their tests, shared helpers still used by planner/static lists/snapshots/exports (`SEG-005`); archived oracle evidence (not runtime code) |
| `LEG-004` | Embedded DDL bridge, shims, duplicate framework migration path/initial DDL-executing migration, obsolete tables/columns/functions from earlier removals, handwritten readiness probes, embedded DDL file embedding/reference | Single ordered migration chain (`MIG-002`), fresh-install vs upgrade parity fixture/tests, readiness derived from migration version, schema required by current runtime and retention policy |

Shared helpers: a module/function may be deleted only after a usage scan (Rust compiler + grep
across `crates/`, `apps/`, `bench/`, tests, scripts, docs) shows no remaining references, or
after the remaining callers are migrated in the same change. SQL must stay only in
`storage`/`migrators` boundaries (`CORE-004`); removed SQL/table references must be purged
from both.

## 3. Step-by-step gate per task

For each of `LEG-001`..`LEG-004`:

1. **Freeze evidence**: collect parity test report, shadow comparison summary, drain
   counters/age, flags/telemetry showing zero legacy use, rollback drill result, owner
   approval. Store in the task artifact (no PII).
2. **Prepare deletion diff**: list every removed file/symbol/table/column/trigger/route and
   the retained list; ensure removal is behind the single migration chain (drop migrations
   use expand/contract timing, deprecation window passed). Update docs/READMEs and operator
   notes in the same change; update `TECHNICAL_DEBT.md` item statuses.
3. **Delete in small reviewable pieces** (not one giant dead-code sweep): code paths first
   made unreachable by flags/removal, then schema-object drop migrations after the
   deprecation window, then dead modules/tests. Prefer compile errors and guards over
   leaving dead branches.
4. **Post-removal verification** (§4) must pass before moving to the next task; failures
   block further removal and are fixed or the deletion reverted from source control (not by
   restoring dropped data).
5. **Re-run rollback drill** relevant to the new state (operator upgrade from previous
   release, flag-less rollback expectations, restore/PITR with removed objects absent) and
   update `rollback-strategy.md` status.

## 4. Post-removal verification

| Check | How | Pass condition |
| --- | --- | --- |
| Compilation and unit tests | Full workspace test suite + dashboard Vitest/type check/build | Green; no legacy imports/symbols in code |
| Deletion guards | CI grep/import tests; route coverage test; schema catalog assertions; migration guard | No references to removed modules/tables/routes/triggers; uncovered routes none; fresh install has no obsolete objects |
| Fresh-vs-upgrade parity | `MIG-002` catalog parity fixture upgraded from supported baseline | Zero schema diff after removal migrations; checked-in chain includes drops |
| Read/API/dashboard parity | Re-run `PROD-003`/`PROD-002` fixtures and `bench/sdk-pipeline`; dashboard tests | Same envelopes/props/states; dashboard untouched; SDK pipeline passes |
| Runtime behavior | Smoke (`bench/v0.1`), integration tests, readiness `/readyz` (unified runtime beats only) | Workers healthy via unified runtime; no legacy beat dependency; schema version check passes |
| Data invariants | Erasure canary, audit chain verify, outbox/ledger no-loss, retention hold/expiry checks, block/manifest checksum verification | Invariants hold; no data loss/dup beyond documented at-least-once effects |
| Backup/restore | Re-run restore drill (`LIFE-004`/`EXP-008`) on the post-removal schema/state | Restore succeeds; RPO/RTO recorded; removed objects not expected by code/restore steps |
| Performance sanity | `PERF-001`/smoke after removal (no performance regression from dead code/triggers/workers) | No regression beyond recorded noise; any change measured |

If a task removed tables that prior backups/migration history reference, keep the
restore/rollback instructions aligned with the post-removal chain (old backups restore to
old schema/version; upgrade then runs the chain — test this path in `MIG-002`/`LIFE-004`).

## 5. Dead-code and hidden-reference risks

| Risk | Example | Mitigation |
| --- | --- | --- |
| String/dynamic SQL references | Queries built with table/column names via `format!`/raw SQL in storage modules; trigger names in migrations/readiness probes | SQL grep across `crates/storage`, `migrators`, tests/scripts; schema catalog regression; remove/update readiness probes together with `MIG-002` |
| Feature-flag dead branches | Legacy code retained behind `Legacy` variant after flag removal | Remove enum variants/handlers together with flag retirement; compile-time exhaustiveness; guard test that flags no longer route legacy |
| Serialized legacy contracts | JSON stored in DB/API fields shaped by legacy tables/queries (e.g. segment rule, journey graph, delivery feedback) | Keep serialization contract tests; validate fixtures after dropping old tables; never rename fields silently |
| Duplicate helper retained "just in case" | Shared helpers in `engine/src/segments/*`, `storage/src/segments/*`, journey/delivery claims | Run usage scan; migrate shared users first (planner/static lists/exports) then delete; do not delete shared helper without replacement test coverage |
| Tests/fixtures referencing removed paths | Legacy evaluator tests/oracle harness | Archive differential oracle fixtures/report under documented archive path (LEG-003); keep planner coverage tests; delete tests only for removed behavior |
| Dashboard/handler fallbacks | Routes or branches serving legacy responses when new backend unavailable | Remove only after adapter contract is sole path; keep explicit error/unavailable states (no zero/empty substitution, INV-R4) |
| Migrations/readiness drift | Old migration file still creating legacy table; readiness still checking legacy beat | `LEG-004` removes bridge and derives readiness from migration version; fresh-vs-upgrade parity catches drift; CI guard |
| Docs/operator scripts | README/upgrade notes referencing `migrate --force` only/embedded DDL/legacy workers | Update docs in same change; `OPS-001` runbook review; operator notes validated on populated DB (`PROD-003`) |
| Retention/audit source of truth mistakenly dropped | Send ledger history, audit log, erasure ledger, journey/segment definitions | Explicit retained list in §2.1; retention/privacy review before any drop; `PROD-003`/`SEC-001` check |

## 6. Rollback after removal

- **Before legacy code/tables are dropped** (during cutover/shadow/drain): rollback is the
  per-capability flag + previous binary (`rollback-strategy.md`), with legacy data still
  present.
- **After removal**: flag/server rollback to legacy code is no longer possible. Rolling
  forward/fixing forward with the current code is the strategy; a previous release plus
  old schema/backup requires restore/PITR as the last resort (`rollback-strategy.md`).
- **Dropped data** (expired partitions, drained queue tables, legacy membership tables):
  only restore/PITR can recover, and only within backup/retention/RPO limits; this is why
  removal requires the drain/verification/retention evidence in §1–§3 first.
- Keep the removal commits atomic per task so source-control revert (before data drop) is a
  clean path; once drop migrations ran on production, revert is not a rollback.

## 7. Task acceptance summary

- `LEG-001`: no legacy reader queries/triggers remain; hybrid reader + projections serve
  analytics/dashboard/timelines; old partitions dropped only with backfill/retention
  evidence; tests/guards assert no legacy reads; rollback path independent of legacy reads.
- `LEG-002`: all legacy queues drained/expired and no legacy writers/flags; legacy worker
  ticks/readiness beats replaced by unified runtime loops (`RES-001` role processes);
  obsolete queue tables/columns dropped after deprecation via ordered migrations; imports/
  claims guards pass; retained domain/ledger history preserved.
- `LEG-003`: legacy evaluator deleted; differential oracle archived with report; planner
  covers all rule AST/rolling window/late event/merge/preview semantics; rule AST/preview
  contract unchanged; guards prevent legacy evaluator imports; shared helpers retained
  where still used.
- `LEG-004`: embedded DDL/`include_str!` and duplicate path gone; docs/readiness updated
  (migration-version derived); obsolete tables/columns/functions dropped by ordered
  migrations; fresh-vs-upgrade parity zero diff; CI guard prevents reintroduction.

All four require the four removal conditions in `FEATURE_PARITY_MATRIX.md` and the §1
preconditions; none may be marked complete on code deletion alone.

## LEG-001 cleanup (event-volume rollup)

- Production readers now use the ANA-003 `event_volume_hourly` projection only;
  the `OPENENGAGE_EVENT_VOLUME_LEGACY_ROLLUP` legacy read fallback, legacy
  rollup lag fallback and partition-drop legacy rollup deletion were removed.
- Trigger functions/triggers were already removed from the baseline schema by
  ANA-003; the dormant legacy table itself is dropped with the LEG-004 schema
  cleanup after retention/backfill evidence.
- Rollback no longer depends on legacy event-volume reads; prior projection
  versions serve as rollback read targets. `legacy_removal_guards` test fails
  CI if production source references the legacy rollup table again.

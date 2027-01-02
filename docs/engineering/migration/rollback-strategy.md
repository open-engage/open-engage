# Rollback strategy

Status: **Historical staged-migration proposal; current pre-release procedure is in the runbooks**. Updated: 2027-01-02.
Repository state: HEAD `4606307`.
Tasks: `PROD-003` (rollback exercised gate), `EXP-008`/`LIFE-004` (restore/PITR drill),
`OPS-001` (runbooks), `MIG-002` (schema runner); decisions ADR-017, ADR-018, ADR-022;
risks R-10, R-11, R-24; owner question `OQ-11` (durability).

This earlier plan assumed per-capability legacy flags and an API compatibility window.
Those assumptions are superseded for first release (OQ-14 resolved; no external users).
Do not use the flag-flip guidance below for current deployments. Follow the current
[upgrade/rollback runbook](../../operations/upgrade-rollback-runbook.md) and
[backup/restore runbook](../../operations/backup-restore-runbook.md); the pre-release
checklist records tested data-preserving migrations and restore evidence.

## 1. Principles

1. **Minimise rollback distance.** Cut over reads then writes/consumers per capability,
   behind flags, with legacy data retained until verification + hold. Every step must have
   a tested way back without restoring the database.
2. **Forward-only schema, backward-compatible code.** Production schema rollback is not
   used. Expand/contract keeps old and new code working during overlap; rollback of the
   code release never depends on `down()`/schema downgrade (`database-migration.md`).
3. **Never destroy evidence to roll back.** Source log rows, manifests, outbox/ledger
   entries, audit chains and erasure records are retained per rollback hold; a rollback
   must not clear durable state or blindly retry ambiguous external effects.
4. **Flag flip is not free of data.** A read flag can move back trivially while old data
   exists; a write/consumer flag only moves back if the old path can still safely process
   the new path's committed work (or that work is drained/handed over with idempotency).
5. **Rollback drills are evidence.** Each capability's rollback path is exercised before
   legacy removal (`PROD-003`); restore/PITR is drilled separately (`EXP-008`, `LIFE-004`).
6. **Decision rights and triggers are explicit.** On-call operator can flip a capability
   flag back under pre-approved conditions; data-destructive actions and PITR require the
   named owner/incident commander and recorded justification.

## 2. Rollback media (ordered from cheapest)

| Medium | Works while… | Cannot recover |
| --- | --- | --- |
| Per-capability flag (`New` → `Shadow`/`Legacy`) | Legacy code and data path still deployed/retained | Side effects already sent; derived state incompatible with old reader |
| Previous binary / config rollback | Schema is backward-compatible (expand-only, N-1 code works) | Data written only by new code that old code cannot read |
| Pause/abort background job (backfill/compaction) | Manifests are atomic; source rows retained | Already-expired source partitions; already-rewritten blocks (unless generation retained) |
| Drain/hand-over unified queue | Legacy queues/tables still present and safe to resume | Ambiguous provider outcomes (manual disposition required) |
| Data repair/forward fix | Problem isolated; invariants allow targeted script/job | Broad corruption/loss |
| Restore/PITR (last resort) | Backup + WAL archive intact and restore verified | External side effects after recovery point; objects outside PG (unless separately backed up); post-backup erasures/audit records must be re-applied/verified |

No option except restore covers external provider effects (emails/SMS/push/webhook
deliveries, partner syncs). That is why the side-effect ledger (`INT-001`/`INT-004`) treats
ambiguous outcomes as manual review and never blindly retries; rollback of a consumer must
preserve this.

## 3. Per-phase rollback matrix

| Phase / capability | Rollback action | Data implications | Point of no return | Decision owner |
| --- | --- | --- | --- | --- |
| 0. Baseline/parity (`BASE-001`, `BASE-002`) | None needed (no production change); fixtures/harness changes revert via source control | None | None | — |
| 1. Schema runner adoption (`MIG-002`) | Stop before applying if preflight/checksum/lock fails; failed transactional migration rolls back in DB; fix forward or restore previous binary with schema still expanded (old code tolerant) | History table/baseline is additive; no destructive DDL in adoption | Once a later contract migration drops old columns/tables | DB engineer + incident commander |
| 1. Experiments/decisions (`EXP-*`) | N/A (isolated harnesses; provisional ADR reverted/changed) | None | None | Architecture owner |
| 2. Format/block foundations (`FMT-*`, `STO-001`/`STO-002`) | Not enabled in production paths; revert deploy/disable compaction role; staging/manifest rows can be deleted/invalidated without touching row log | Row log remains canonical; unverified blocks are derived | None until reads depend on blocks / source rows dropped | Storage owner |
| 3. Backfill / compaction (`STO-003`..`STO-006`) | Pause backfill/compaction role; keep staging orphans for cleanup; do not hide/delete source rows; disable `STO-004` read flag → legacy row reader while rows retained; supersede/delete unverified generations | Source partitions/rows retained during hold; late-event window readers fall back to row log; no canonical data destroyed | Source partitions dropped/expired (`LEG-001`/`LIFE-002`) or legacy rows purged after hold | Storage/DB owner |
| 3. Erasure/retention (`STO-008`, `LIFE-002`/`003`) | Do **not** roll back completed erasures/expiries; resume interrupted saga; a failed block rewrite leaves tombstone/window blocked for reads per design | Erasure/expiry is irreversible by policy; restore must re-apply erasure/key destruction | Any completed erasure purge or retention expiry | Privacy owner + incident commander |
| 4. Ingestion (`ING-001`..`ING-004`) | Set ingest capability flag `Legacy`; keep receipt version negotiation/header behavior; verify dual paths not writing simultaneously; replay only idempotent keys | Dedupe keys/content hash shared; new log schema expand-compatible; no application dual-write | Old ingest code removed (`LEG-001`/`LEG-002`) or dedupe retention window elapsed without cutover validation | API/ingestion owner |
| 4. Durable execution/consumers (`DUR-*`, `RES-*`, `OBS-*`) | Disable new consumer capability flag; stop new consumers and hand back unprocessed work to legacy queue **only if** legacy path/tables still exist and no duplicate side effect is possible; ambiguous external effects → manual review; leases/fencing prevent stale workers (`EXP-007`) | Outbox/task queue/ledger entries must not be cleared; idempotency keys preserved; drained legacy work may need reconciliation | Legacy workers/queue tables dropped (`LEG-002`) or old queue drained and deleted | Runtime owner + incident commander |
| 4. Segmentation (`ID-001`, `SEG-001`..`SEG-006`) | Flip planner/evaluator flag to `LegacyEvaluator`; shadow mode stays comparison-only; legacy membership tables retained; re-run old evaluator from definitions if needed | Segment membership derived; definitions/rule AST preserved; backfilled membership can be rebuilt; dirty queue hand-over must preserve dirty users | Legacy evaluator/membership tables removed (`LEG-003`) | Segmentation owner |
| 4. Analytics/projections (`ANA-001`..`ANA-005`) | Flip dashboard/usage read flag `Legacy` → legacy rollup/row queries; disable projection writers; rebuild projections from canonical storage using `ANA-002` framework | Trigger rollup removal must wait until projections verified; `event_volume_hourly` parity holds; projections are rebuildable | Trigger rollup objects/legacy reads removed (`LEG-001`, `ANA-003`) and old partitions expired | Analytics owner |
| 4. Customer journeys/integrations (`WF-002`, `INT-001`..`INT-004`) | Stop new journey/integration dispatch only through the documented application shutdown path; keep ledger entries; route ambiguous external outcomes to manual disposition; retain delivery/connector/import recovery until drained | Journey waiters/signals and outbox/ledger state are preserved; no blind retry of sends | Legacy queues/workers/tables removed (`LEG-002`); ambiguous rows resolved | Journey/integration owner |
| 4. Search (`SRCH-001`..`SRCH-004`) | Flip search flag to PostgreSQL indexes/legacy search; disable Tantivy build if descoped (`EXP-005`); rebuild indexes from blocks/log | Search segments rebuildable; no canonical loss | Search index-only data (if any) discarded; canonical storage unaffected | Search owner |
| 5. Dashboard/API (`PROD-001`..`PROD-003`) | Flip per-capability API flag `New` → `Legacy`; dashboard needs no deploy/rollback; previous binary if needed (schema expand-compatible) | Inertia props/JSON envelope unchanged; no data migration by dashboard | Legacy handlers/adapters removed after window (`OQ-14`) | API owner + product owner |
| 6. Legacy removal (`LEG-001`..`LEG-004`) | Source-control revert before drop migrations; flag rollback for removed read paths no longer exists after code deletion; previous release requires old schema/data, available only via restore/PITR | Dropped queue/membership/legacy tables, expired partitions irrecoverable without restore | Each drop migration/manual expiry | Architecture owner + incident commander |
| 7. Hardening (`PERF-*`, `SCALE-*`, `REL-*`, `SEC-*`, `OPS-*`) | Roll back optimization changes via release; sharding prototype is not production; runbooks/forward fixes | Threshold/prototype config only | No production sharding in this plan | Platform owner |

## 4. Point of no return (explicit list)

A "point of no return" is when flag/release rollback no longer restores the previous
behavior and only restore/PITR (or forward fix) remains:

1. **Schema contract migrations** dropping/renaming old columns/tables/functions after the
   deprecation window (`MIG-002` expand/contract; `LEG-004` drops).
2. **Expired or dropped source row partitions/blocks** (`STO-005` hold release,
   `STO-007`/`LIFE-002`, `LEG-001`). While hold is active and rows exist, rollback to
   legacy reads is a flag flip; after deletion it is not.
3. **Drained legacy queue tables removed / legacy workers deleted** (`LEG-002`).
4. **Legacy evaluator/membership tables removed** (`LEG-003`).
5. **Legacy API handlers/adapters removed** after `OQ-14` window (`PROD-003`/`LEG-*`).
6. **Embedded DDL bridge removed** (`LEG-004`) — old migration paths cannot recreate old
   schema.
7. **Completed erasure/retention expiry** — irreversible by policy, never rolled back
   (`LIFE-002`/`LIFE-003`).
8. **External side effects already executed** — rollback cannot un-send; ledger/manual
   disposition required regardless of database state.

Every removal task records which item(s) it crosses and the last known restorable point
(backup/PITR target) in its evidence.

## 5. Restore/PITR — last resort

Use only when forward fix and flag/binary rollback are impossible or data is corrupt/lost
beyond targeted repair.

### 5.1 Preconditions

- `EXP-008`/`LIFE-004` procedure exists and has been drilled on disposable PostgreSQL with
  the current schema (row log + blocks + manifests + outbox/ledger + audit + vault).
- Backup + WAL archive are intact up to the target; recovery point is chosen explicitly
  (timestamp/LSN) with the incident commander.
- **Keys are separate from database backups** (`APP_KEY`, `OPENENGAGE_MASTER_KEY`,
  `PII_HASH_KEY`, provider secrets/OAuth credentials): restore requires the correct key
  material; losing keys makes restored ciphertext unusable; using wrong keys breaks auth/
  encryption/decryption. Never store keys inside the DB backup.
- Understand what restore does **not** roll back:
  - external provider sends/deliveries and callbacks after the recovery point —
    reconcile ledger idempotency/receipts; ambiguous outcomes go to manual review, never
    blind retry (`INT-004`);
  - object storage/cold tier blocks or external backup targets, if enabled, are not part
    of PostgreSQL PITR (must have their own snapshot/versioning or be rebuilt from the
    row log/blocks if available);
  - erasure/key-destruction events after the recovery point must be re-applied; a restored
    older backup can resurrect pre-erasure ciphertext unless key destruction is rechecked —
    run the erasure canary and key-destruction ledger check before serving traffic.

### 5.2 Procedure outline (to be finalised by `OPS-001`/`LIFE-004`)

1. **Declare incident & freeze**: stop writes/consumers/compaction (or route traffic away);
   record target recovery point and reason; notify owners.
2. **Isolate**: provision/restore into a new PostgreSQL instance/volume rather than
   overwriting the only copy; keep the failed instance for forensics.
3. **Restore base backup + replay WAL** to the target point (or logical restore option as
   documented); verify timeline/LSN and no WAL gaps; start PostgreSQL read-only first.
4. **Verify before traffic**: schema version/checksum matches expected release (or run
   migration chain as documented for older backups); row counts/checksums vs backup
   manifest; block/manifest states readable and checksum-valid; outbox/ledger integrity;
   audit chain verify; erasure canary/key destruction; encrypted vault access with correct
   keys; `/readyz` (after app start) and worker beats.
5. **Reconcile side effects**: inspect ledger for in-flight/ambiguous sends after recovery
   point; reconcile provider receipts/callbacks; do not replay blindly.
6. **Switch traffic** with flags at safe mode (`Legacy`/read-only or new path as verified);
   monitor errors, lag, queue growth, duplicate effects; record achieved RPO/RTO, data
   gap, manual dispositions, follow-up actions.
7. **Post-incident**: update runbook, preserve artifacts/logs, review root cause and
   whether the removal gate that led here was premature.

### 5.3 RPO/RTO expectations

- With `synchronous_commit=on`/`fsync` and intact WAL archive, **RPO is 0 for acknowledged
  commits** in theory; this is **not verified** until `EXP-008` drills it (including the
  target "after commit before HTTP response" case). Async durability settings (`OQ-11`)
  may lose the tail; document per deployment.
- **RTO** is unknown until `EXP-008`/`LIFE-004` measure restore time at realistic sizes
  (backup size/time, WAL replay, verification); no tier or restore-time guarantee is
  claimed in this blueprint. Restore time grows with data/WAL; at high-rate tiers it may
  exceed business tolerance — that is a risk and capacity input, not a solved problem.

## 6. Drill requirements (before removal gates)

| Drill | Scope | Required evidence | Gate |
| --- | --- | --- | --- |
| Capability rollback drill | For each retained capability (`ingest`, `profiles`, `segments`, `journeys`, `delivery`, `connectors`, `privacy`, `imports`, `analytics`, `search`, dashboard/API), exercise the documented recovery path on a populated fixture while traffic runs | Parity preserved; no duplicate side effects; in-flight work accounted; time to recover; operator steps | `PROD-003`; required before `LEG-*` |
| Schema migration failure drill | `TestDb` disposable DB: failing transactional migration, invalid concurrent index, checksum tamper, concurrent migrator lock, upgrade from baseline | Clear failure; no partial history/objects; recovery documented; old code works with expanded schema | `MIG-002`; rerun in `OPS-001` |
| Backfill/compaction abort drill | Pause/kill backfill/compaction at each state transition; restart | No visible partial block; source rows untouched; resume idempotent; flag fallback to legacy reads works | `STO-005`/`STO-003` fault tests + `REL-001` |
| Consumer hand-over drill | Stop new consumer, hand back unprocessed work to legacy (if retained) or drain to completion; lease expiry/stale worker attempt (`EXP-007`) | No skipped work (`INV-C2`), no duplicate effect beyond documented at-least-once; ambiguous sends to manual review | `DUR-001`/`002`, `INT-004`, `REL-001` |
| Dashboard/API rollback drill | Switch `/v1`/Inertia prop capability flag to legacy with dashboard unchanged; run Vitest/contract tests | No frontend deploy; all states preserved; no 5xx/authz drift | `PROD-001`/`002` |
| Restore/PITR drill | Disposable PG 18 + separate backup target; synthetic events/profiles/consents/dedupe/outbox/ledger/audit/vault; restore to after acknowledged commit, mid-transaction; repeat median of 3; include blocks/manifests | Measured backup/restore time, RPO/RTO, verification pass, gaps/gotchas, commands; runbook captured | `EXP-008`, `LIFE-004`; rerun after blocks/manifests and after removal schema |
| Operator upgrade/rollback drill | Populated installation: upgrade chain (`migrate --force`), smoke/readiness, rollback to previous release (flag/binary), then re-upgrade; test restoring old backup + running chain | Documented steps work without surprises; fresh-vs-upgrade parity; data preserved | `OPS-001`, `PROD-003` |

Drill rules: use disposable databases (`TestDb`/throwaway instance), never production;
record exact environment/versions/commands/artifacts; repeat critical runs (≥3) and report
spread; a failed drill blocks removal and records a risk/owner; re-run drills when storage
format/compaction/removal changes the state (blocks/manifests added, tables dropped).

## 7. Operator runbook (to be finalised in `OPS-001`)

**Before any migration/cutover:**

1. Verify backup recent and restore drill current for this schema; verify keys (`APP_KEY`,
   `OPENENGAGE_MASTER_KEY`, `PII_HASH_KEY`) are available outside the database backup.
2. Verify schema/migration status (`openengage migrate --force` preflight/plan once
   `MIG-002` adds it), disk headroom for compaction peak (1.3–2× steady primary, pending
   `EXP-004` measurement), WAL archive health, pool/connection budgets.
3. Record baseline flags/modes, queue depths/ages, worker readiness (`/readyz` requires
   the six worker beats fresh), error/latency metrics. Do not start if a legacy queue has
   unknown ambiguous outcomes or a test/parity gate is red.
4. Pause backfill/compaction if it competes with a planned switch; create/verify future
   partitions.

**During cutover:** change one capability at a time; watch 5xx, parity/shadow divergence,
authz failures, p95/latency, queue lag, dedupe/duplicate reports, ledger ambiguous count,
disk/WAL; keep the previous flags/data intact. Never clear outbox/ledger/queue tables
before drain evidence.

**Rollback decision triggers (flip back immediately, then investigate):**

- parity/contract divergence beyond documented tolerance, dashboard/API errors or wrong
  data shown, authz/permission regression, receipt/idempotency mismatch;
- consumer duplicate external effect or skipped work indicator (stop and inspect first);
- sustained latency/SLO breach or queue lag growth caused by the new path;
- unexpected disk/WAL spike or compaction/backfill starving ingest.

**Escalate to data repair / restore/PITR only when:** corruption or loss is confirmed,
forward fix is unsafe, and flag/binary rollback cannot restore correctness; follow §5 with
incident commander and verification gates before traffic.

**After rollback:** preserve logs/artifacts (no PII), record timeline/decision/trigger and
data state, reconcile ledger/external effects, re-run parity/drill before retrying cutover,
update this runbook and risk register.

The PROD-001 capability-mode flags were removed pre-release; rollback is a
previous-binary deploy or forward fix. Verified operator commands are
`openengage migrate --force`, `openengage status`/`doctor`, and readiness at
`/readyz`.

## 8. Non-goals and risks

- No automatic rollback/self-healing or automated data migration reversal; no schema
  downgrade migrations in production; no claim that PITR recovers external side effects or
  object storage.
- **R-10** (cutover divergence/loss), **R-24** (restore never exercised), **R-11**
  (dashboard drift) and **R-03/R-04** (compaction/backfill crash/amplification) remain open
  until the named drills/experiments produce evidence; this document defines required
  drills and gates, not completed assurance.

## Compatibility capability flags (removed pre-release)

The PROD-001 `OPENENGAGE_COMPAT_<CAPABILITY>` flag layer (`legacy|new|shadow`)
was never wired into request handlers and was removed in the pre-release
cleanup together with its coverage fixture. Rollback for a capability is now a
previous-binary deploy or forward fix; the canonical handlers are the only
request path. See `PRE_RELEASE_REFACTOR_CHECKLIST.md`.

## LEG-001 rollback note

Event-volume rollback uses the previous active ANA-002 projection version /
projection rebuild path, not the removed trigger-maintained rollup read path.

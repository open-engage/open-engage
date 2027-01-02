# Storage migration

This migration plan is retained as historical architecture context. Its former benchmark,
database integration, and fault-injection references are not active commands; generated
evidence was removed under the current unit-only policy in the root `AGENTS.md`. Storage
durability and migration behavior remain production concerns, while capacity and restore
claims require deployment-specific evidence.

Status: **Recommended for owner review** (not owner-approved). Date: 2026-12-31.
Repository state: HEAD `4606307`.
Tasks: `STO-001`..`STO-008` (M02–M03/M10), `FMT-001`..`FMT-005`, `LIFE-001`..`LIFE-003`;
decisions ADR-003, ADR-004, ADR-018; experiment gates `EXP-002`, `EXP-003`, `EXP-004`,
`EXP-008`; owner questions `OQ-02`, `OQ-10`, `OQ-13`.

This document describes the migration from **row-only daily partitions** to the **hybrid
row log + immutable Parquet blocks + manifest** storage model, including backfill, dual-read,
verification, erasure, expiry and rollback. It is a design blueprint: no data was migrated,
no experiment was run and no production code/schema changed.

## 1. Current state and target state

**Verified source state (HEAD `4606307`):**

- `events.events` is a daily `RANGE`-partitioned heap on `occurred_at` with a `DEFAULT`
  partition, composite PK `(occurred_at, event_id)`, `properties jsonb` (≤32 KB), two
  secondary B-trees (`(user_id, occurred_at DESC)`, `(type, user_id, occurred_at DESC)`),
  `message_id`, `anonymous_id`, `source`.
- `events.ingest_dedupe` holds PK `event_id`, unique partial index on `message_id`, content
  hash and 24 h expiry; `events.event_schemas` and `events.event_quarantine` exist.
- Ingest writes event rows plus dedupe rows, journey signals, dirty-user rows, counters and
  (currently) trigger-maintained `analytics.event_volume_hourly` in the same transaction.
- Historical synthetic DB growth was **1,124 B/event** (**Measured (historical)**; excludes
  WAL/backups), while reference raw payload is 512 B. No Parquet/columnar/search stack
  exists in the workspace.
- Retention is by partition maintenance (`maintain_partitions` every 60 s, historically
  hourly); no block/manifest lifecycle exists.

**Target state (ADR-003 / ARCHITECTURE §5, to be built):**

- **Hot row log**: `events.events` (schema evolved by `FMT-005`/`STO-001`) remains the
  durable intake target and serves recent point reads/timeline/dedupe/consumers. Hot window
  `H` is configurable in hours–days (`OQ-02`), default small (example 1 day in
  `benchmarks/capacity-model.md`).
- **Sealed blocks**: closed time windows are encoded as canonical columnar Parquet+Zstd
  blocks (`FMT-001`, `FMT-002`, defaults from `EXP-002`), stored as `BYTEA` rows in
  PostgreSQL (`STO-002`), with promoted columns (`FMT-004`) and statistics. Whole-block vs
  chunked layout is decided by `EXP-003`.
- **Manifest**: crash-safe state machine (`FMT-003`, `STO-002`) tracks block generation,
  window range, status (`staging` → `committed` → `visible` → `superseded`/`deleted`),
  checksums, counts, schema version and tombstones. **INV-D2/D3**: commit block bytes +
  manifest before any source log row is deleted; readers resolve against a consistent
  manifest snapshot; a crash leaves the old or new state, never a partial one.
- **Derived state**: `STO-004` hybrid reader answers reads over log + visible blocks with
  projection pushdown; compaction (`STO-003`/`STO-006`) seals windows and re-seals late
  events; projections (`ANA-002`) and search (`SRCH-*`) are rebuilt from canonical storage.

## 2. Dual-read adapter (no dual-write)

The `EventStore`/`EventReader` traits (`CORE-004`) expose one canonical read/write API:

- **Writes** go to **one** path: the transactional row-log append (`STO-001`). There is
  **no application-level dual-write** of events into blocks or a second store. Blocks are
  derived exclusively by compaction/backfill reading the canonical log; this avoids
  divergence, double accounting and two write failures (`R-10`).
- **Reads** (`STO-004`) merge:
  1. visible blocks whose window intersects the time range (with late-event generations
     and tombstones applied) via manifest snapshot;
  2. row-log rows not yet sealed/hidden (hot window and open partitions), with a boundary
     rule so a row visible in both is returned exactly once (block manifest records the
     sealed key range/watermark; log rows for a sealed generation are hidden only after
     verification and generation visibility).
- **Legacy reader v0** remains available until `STO-004` parity is proven and retained data
  is in blocks or expires (`FEATURE_PARITY_MATRIX.md` adapter table). A flag selects
  legacy vs hybrid read per capability/workspace (read-only shadow comparisons first).
- **Projection pushdown**: readers pass required columns/predicates; blocks decode only
  projected columns, log rows use SQL. Exact SQL/engine behavior for analytics is `ANA-*`
  (DataFusion behind a trait, `EXP-001`).
- **Dedupe/identity/state** are not moved into blocks: `ingest_dedupe` (bounded window),
  profiles, consents, outbox, delivery ledger, journey state remain relational tables in
  PostgreSQL. Blocks hold canonical events + promoted columns only.

## 3. Backfill (`STO-005`)

### 3.1 Preconditions and policy

- `FMT-001`..`FMT-004` block writer/reader/checksums/manifest implemented and proven on
  fixtures; `STO-002` block store + manifest state machine tested with crash injection;
  `STO-003` seal path working on live closed windows; `STO-004` hybrid reader parity on
  fixtures; `EXP-002/004` defaults recorded (or explicit provisional defaults accepted by
  owner).
- **Owner policy (`OQ-13`)**: whether historical partitions are backfilled or allowed to
  expire under retention. Default blueprint recommendation: **backfill retained history**;
  never backfill data that is already due for expiry just to delete it later, unless the
  owner approves expiry-only. Expired data must not be resurrected.
- **Retention hold**: while backfill/verification is in progress, partition maintenance
  must not drop source partitions that are candidates for backfill. Implement a hold
  marker checked by partition expiry (`LIFE-002`/`STO-007`) and released per verified
  window. No indefinite hold: each hold has an owner, reason and review date.

### 3.2 Order and flow

**Order: oldest-first** (oldest closed partitions first). Rationale: they are already
closed/immutable, least likely to receive new events; sealing them frees row/index storage
and validates the pipeline on low-churn data; it aligns with retention (oldest would expire
soonest, so verification frees hold pressure early). Newer closed windows follow; the
active hot window `H` and open partitions are **not** backfilled — they are sealed naturally
by compaction (`STO-003`) once closed.

Per-window algorithm (idempotent, resumable by window ID and generation):

1. **Inventory**: list daily partitions and row ranges, counts, min/max `occurred_at`,
   partition boundaries, presence in `events_default`, existing blocks/manifest generations.
   Store plan (window, source partitions, target generation, status) in lifecycle/backfill
   metadata (new table in chain migrations) — never only in operator memory.
2. **Freeze window boundary**: confirm window is closed (past grace/late-event debounce per
   `STO-006`); record a snapshot/watermark. For a window still receiving late events, either
   wait or include current log rows and schedule re-seal.
3. **Read rows** in bounded batches (keyset on `(occurred_at, event_id)`), encode canonical
   records with `FMT-001` version, promote columns per `FMT-004` config.
4. **Write block bytes + manifest generation** (`STO-002`) in `staging`; verify checksum and
   row count; commit manifest as `visible` atomically with generation pointer flip. Until
   visibility, readers see the old source (log) only.
5. **Verify** (§4). Mark window `verified` only after counts/checksums/query parity pass.
6. **Hide source rows**: readers exclude verified sealed windows from the legacy row path
   (manifest boundary) while keeping the rows physically until the rollback hold period
   ends. No row is deleted before verification and rollback window.
7. **Release hold/expire**: after verification + retention/rollback hold (owner policy,
   e.g. one release cycle or configured days), allow normal partition/block expiry to drop
   the source rows (`STO-007`/`LIFE-002`). Deletion is a lifecycle job, not part of backfill
   verification.

Workers run as a **role-separated compaction/backfill process** (`RES-001`, `LIFE-001`),
not the HTTP-serving process, with bounded CPU/IO and rate limits.

### 3.3 Throttling and resume

- **Throttle**: configurable rows/bytes per batch, batch interval, max concurrent
  backfill windows (default 1), and IO/lag guards: pause if ingest ack p95/queue lag or
  disk headroom crosses thresholds (`LIFE-001`/`OBS-001`); no unbounded transaction; no
  >N GB WAL burst; per-window checkpoint updates committed.
- **Resume**: every window is restartable from its persisted state; staging blocks for an
  incomplete generation are garbage-collected or resumed idempotently; re-running a
  completed window is a no-op (checksum/manifest existence check). A crash at any step
  leaves old rows visible and no visible corrupt block (INV-D2/D3).
- **Pause/abort**: operator command pauses new windows, lets in-flight finish or rolls back
  its staging manifest; hiding/deletion is disabled while paused.
- **Capacity**: compaction/backfill temporary disk peak is provisioned as headroom;
  `EXP-004` measured on the reference fixture that **2× headroom is sufficient and 1.3× is
  insufficient** (level-merge peak 1.60× pre-job; hybrid row-log+block co-residency 11.26×
  steady), with chunk-layout WAL and concurrent-workload peaks still unmeasured. Backfill runs
  in the background and must not starve ingest (role separation, bounded pools, IO limits).

## 4. Verification

A window is not hidden/deletable until all of these pass and are recorded with the window
ID and artifact:

| Check | Method | Failure action |
| --- | --- | --- |
| Row count | Source count (snapshot/watermark) == block row count == manifest count | Abort/hide not allowed; keep staging, investigate |
| Content checksum | Canonical ordered event digest (ID + occurred_at + type + user_id + payload fields) computed from source rows and decoded block rows | Same; checksum mismatch marks block corrupt |
| Round-trip/schema | Decode block with reader; required columns/types preserved; promoted columns match source; JSON numbers/strings preserved | Reject block; fix writer/schema evolution before retry |
| Query parity | Frozen fixture/differential queries (timeline, profile events, funnel/aggregate samples) over legacy SQL vs hybrid reader for the window; tolerances documented, no unexplained divergence | Keep legacy read for window; log defect |
| Manifest/crash | Inject crash before/after block commit and manifest commit; restart; verify old-or-new state, no partial visibility, no duplicate/missing keys | Block cutover; fix state machine (`FMT-003`/`STO-002`) |
| Erasure/tombstone | Erased subject absent from decoded block/manifest/gen; erasure saga completes after crash (`LIFE-003`) | Block window/remove block evidence |
| Corruption detection | Flip bytes/corrupt checksum | Reader fails loudly; never returns wrong data |

Verification artifacts exclude PII (hashes/counts/IDs only) and are retained with the
migration/backfill report. `EXP-008` restore checks verify blocks/manifests survive backup/
PITR and restore; until then no source rows are purged.

## 5. Late events, re-seal and open windows

- New events always go to the row log first. An event whose `occurred_at` falls inside an
  already sealed window (late event) is **not** dropped or silently written into an
  immutable block row; it remains in the log and marks the window dirty for re-seal.
- `STO-006` composes a new generation: merge existing visible generation + late log rows
  into a new block generation (leveled/size-tiered), commit new manifest pointer atomically,
  mark old generation `superseded`, then allow old bytes cleanup after readers drain
  snapshots and rollback hold. Debounce/minimum window age and rate limits prevent re-seal
  storms (`R-05`).
- **Read correctness** while a window is open/dirty: hybrid reader returns visible
  generation plus unsealed log rows for that window (deduplicated by event ID/key range), so
  late events are visible before re-seal completes. Visibility watermark must not hide
  unsealed rows (commit-order-safe consumption/watermark, `DUR-002`, `EXP-007`).
- **Backfill interaction**: a window cannot be hidden/expired while it has unsealed log
  rows or pending late events. Backfill's source snapshot + manifest boundary must account
  for rows committed during/after snapshot; use transaction snapshot + follow-up re-seal
  check before hiding.
- Hot window `H` policy controls how long recent data stays row-only; it is a product/
  capacity tuning parameter (`OQ-02`), not a correctness boundary. Changing `H` affects
  storage cost (`benchmarks/storage-cost-model.md`) and late-event re-seal frequency.

## 6. Erasure, retention and expiry across the hybrid model

- **Erasure (`STO-008`, `LIFE-003`)**: deleting a subject's rows in the row log is no
  longer sufficient. The erasure saga records tombstones, rewrites affected visible blocks
  (read-modify-write per block, new generation or tombstone-filtered view), updates
  manifest/tombstone state, removes/re-seals derived projections/search segments/exports,
  destroys the per-subject vault key, and reports remote actions. Crash-resume is required
  at each step; verification asserts no readable PII remains in log, blocks, vault or
  exports (F11). Erasure must not wait for retention expiry; a block rewrite is the
  accepted cost. Backups rely on key destruction + retention expiry of backup media (state
  this honestly in erasure reports).
- **Retention/expiry (`STO-007`, `LIFE-002`)**: retention is by data class (raw events,
  dedupe window, signals/outbox/ledger audit, projections, exports). Row partitions and
  block generations expire via lifecycle jobs tied to policy, with the retention hold
  respected during backfill. Expiry is irreversible: it is a **point of no return** for
  that data. Default policy is an owner decision (`OQ-02`); cold/object tiering is optional
  (`OQ-10`) and only after lifecycle/restore/erasure are proven with it.
- **Dedupe/signals**: `ingest_dedupe` stays bounded (24 h verified) and is not backfilled
  into blocks; legacy unconsumed `journeys.journey_signals`/dirty rows from the historical
  fixture are not migrated as canonical data — consumers drain or expire them per
  `DUR-003`..`DUR-005`/`LEG-002`.

## 7. Read cutover, rollback and point of no return

| Stage | State | Rollback |
| --- | --- | --- |
| 0. Fixtures | Blocks/backfill run only on fixtures/disposable DBs | Delete fixtures |
| 1. Shadow backfill | Blocks written for closed windows in background; reads still legacy; verify counts/checksums/queries | Delete staging/unused blocks; source rows untouched |
| 2. Hybrid reads (flag) | `STO-004` serves reads over blocks + log; legacy row path still owns/holds rows; per-workspace flags | Flip flag to legacy row reader; blocks remain for retry |
| 3. Backfill complete, hidden not deleted | All retained eligible windows verified; source rows hidden from reader but physically retained during hold | Disable hide/flag → legacy reader reads physical rows; delete/invalidate blocks for affected windows if needed |
| 4. Compaction-only steady state | New windows sealed by `STO-003`/`STO-006`; no writes to blocks from app | Roll back code to prior reader; blocks are derived, row log remains canonical for open windows |
| 5. Legacy row partitions expired/dropped (`LEG-001`/`LIFE-002`) | Old partitions per retention policy removed after hold; rollback to row-only for expired data impossible | **Point of no return** for expired data: restore/PITR is last resort (`rollback-strategy.md`); data within retention is in blocks and readable by current/hybrid reader |

Rules:

- Never delete source rows before verification + hold; never hide a window with pending
  late events; never clear outbox/ledger/source-of-truth state as part of storage
  migration.
- Rollback from hybrid reads is a flag flip **while legacy rows are retained**. Once
  partitions are dropped/expired, the hybrid reader is the only reader; rolling forward is
  the strategy and restore/PITR covers catastrophic failure.
- Compaction/backfill can be stopped at any time because manifests are atomic; cleanup of
  orphaned staging blocks is a lifecycle task.

## 8. Task mapping and acceptance

| Task | Role in this migration | Key acceptance |
| --- | --- | --- |
| `FMT-001`..`FMT-005` | Canonical encoding/version, Parquet writer/reader/checksums, manifest schema, promoted columns/evolution, row-log schema/partition policy | Round-trip/checksum tests; defaults from `EXP-002`/`003`/`004`; schema evolution |
| `STO-001`, `STO-002` | Transactional log append, block repository + manifest crash-safe state machine | INV-D2/D3 fault-injection tests; checksum validation |
| `STO-003` | Time-window seal + crash recovery | Closed-window seal visible atomically; no row deleted before manifest commit |
| `STO-004` | Hybrid reader over log + manifest blocks with projection pushdown | Fixture query parity; no duplicates/missing across boundary; legacy reader fallback |
| `STO-005` | Backfill row partitions into blocks with verification | Oldest-first, resumable, throttled; counts/checksums/query parity; hold honored; zero source deletions before verification |
| `STO-006` | Leveled/size-tiered compaction, late-event re-seal | Generations atomic; debounce/rate limit; late events visible/merged; superseded bytes cleanup safe |
| `STO-007`, `LIFE-002` | Retention and partition/block expiry per data class | Policy-driven, hold-aware, no data lost before verification; expiry auditable |
| `STO-008`, `LIFE-003` | Block-aware erasure with verification | No readable PII in log/blocks/vault/exports; crash-resume; tombstone propagation |
| `LIFE-001` | Compaction scheduler, rate limiting, headroom | Backfill/compaction pauses under pressure; disk headroom respected |
| `LIFE-004`/`EXP-008` | Backup/restore/PITR drill with blocks/manifests | Restore invariants pass; RPO/RTO documented; blocks readable after restore |
| `LEG-001` | Remove legacy row event read paths + trigger rollup after cutover (M12) | No legacy readers/triggers; partitions only dropped after evidence; rollback path no longer needs legacy reads |

Overall acceptance: `STO-004` parity and `STO-005` verification green on production-shaped
fixtures; fault injection (`REL-001`) covers crash/lease/compaction/erasure interruption;
`EXP-004` measured WAL/bytes/headroom; `EXP-008`/`LIFE-004` restore drill passed; owner
policy for `OQ-13`/`OQ-02` recorded. Capacity and cost assumptions are updated with measured
values before any tier promise (`benchmarks/capacity-model.md`, `storage-cost-model.md`).

## 9. Non-goals and risks

- No application dual-write to blocks/second store; no block format without EXP-002/003/004
  calibration; no custom binary format; no extension dependency.
- **R-01** (format savings may not materialise), **R-03** (compaction amplification),
  **R-04** (crash-safety), **R-05** (late-event storm), **R-06** (block erasure cost),
  **R-24** (restore never exercised) remain open until the experiments/drills complete;
  this design gates them rather than claiming them mitigated.

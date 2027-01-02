> **Historical engineering record:** This document preserves earlier planning, test commands and results. Removed integration, database, end-to-end, contract, OpenAPI-test, fault-injection, load and benchmark checks are not current gates or current-tree evidence. Follow root `AGENTS.md` and `implementation/TEST_STRATEGY.md` for current validation.

# Implementation status and quality gates

> Pass-2 note (2027-01-01): the historical sections below record implementation at base `e2653a6`. Rollout/compatibility flags mentioned there were removed in the pre-release cleanup; see [`PRE_RELEASE_REFACTOR_CHECKLIST.md`](PRE_RELEASE_REFACTOR_CHECKLIST.md).

> **First-release workflow disposition (2027-01-02):** WF-001 records a completed
> generic workflow-runtime prototype, but that runtime had no production API or app
> caller and has been removed from the release path. Customer Journeys remain active
> through the Journeys API/dashboard and `JourneyRuntimeAdapter` over `journeys.*` and
> `ops.tasks`/`ops.outbox`. Existing development data is archived under
> `workflow_legacy` by the checksum-gated migration after stopping the old app; the
> populated archive rehearsal and schema-only comparison passed on disposable PostgreSQL
> 18.7 on 2027-01-02 ([evidence](../operations/upgrade-notes-validation.md#first-release-generic-workflow-archive-rehearsal-pass)).
> No live Journey read was run against that archive fixture. Task counts and older integration
> notes below describe historical implementation work, not the current runtime set.

Date: 2027-01-01. Branch `desxz/goal-02-architectural-implementation`, current HEAD `973c048`,
baseline HEAD `4606307` (BASE-001 measured at `9887bf8`, product code identical to `4606307`).
GOAL 02 implementation is **active**. The research blueprint is complete and the project
owner explicitly approved it on 2026-12-31 in [`OWNER_APPROVAL.md`](OWNER_APPROVAL.md).

## Migration policy (2027-01-01)

The project is unreleased, so the ordered migration chain was squashed into a single
baseline `crates/migrators/migrations/0001_initial_schema.sql` (former 0002–0027 folded in
place; migration head/version is now 1). Legacy/framework adoption code and fixtures were
removed. Future schema changes fold into the baseline file rather than adding numbered
migrations; do not renumber or bump migration head expectations. Existing databases created
from earlier chains are not upgraded; recreate them from the baseline.

## Task graph state

| State | Count | Notes |
| --- | ---: | --- |
| Completed | 80 | `GOV-001` (owner approval), `BASE-001` (reproducible PG18 baseline), `CORE-001` (canonical event/rule contracts), `FMT-001` (canonical event codec), `MIG-002` (single versioned migration chain), `FMT-005` (row-log partition policy and safe maintenance), `CORE-004` (storage traits, SQL confinement, role flags), `EXP-001` (DataFusion vs DuckDB bake-off, Python harness, Rust gate open), `EXP-002` (block-format benchmark, Parquet+Zstd default evidence), `EXP-007` (checkpoint protocol experiment, hybrid protocol measured), `STO-001` (transactional event log append repository), `DUR-001` (durable runtime outbox/tasks/leases/fencing, migration 0017), `FMT-002` (Parquet block writer/reader with Zstd, stats, projection/streaming), `BASE-002` (parity corpus v4 and differential oracle harness, 367 cases), `SRCH-001` (transactional entity search indexes, migration 0018), `DUR-002` (gap-free checkpoint protocols, migration 0019), `EXP-008` (backup/PITR/restore drill baseline, provisional 3-run synthetic disposable PG18), `ING-001` (unified chunked ingestion behind endpoint flag), `FMT-003` (block manifest schema and crash-safe visibility, migration 0020), `FMT-004` (promoted property columns and reader schema evolution, migration 0021), `EXP-003` (whole-block vs per-column chunks, quiet-host run satisfies §4; owner OQ-06 decision pending), `EXP-004` (row-log vs block WAL/storage/compaction, 435/435 checks, 2× headroom sufficient, variance waiver disclosed; OQ-05 owner decision pending), `STO-002` (block store repository audit/regression tests + large-block bounded-memory benchmark; no production/migration change; residual whole-block memory risk escalated), `DUR-004` (journey signals/waiters/timers on durable ops tasks/outbox, flag-default legacy with drain rollback; no migration; 22 durable_journeys tests; pre-existing journey_recovery failure recorded), `SEG-001` (rule AST compiler/logical plan and PostgreSQL planned evaluator, migration 0022 per-segment planner mode, differential oracle 34+83 cases, per-segment rollback, observability metric), `WF-001` (durable versioned workflow runtime, migration 0023 renumbered from 0022, fail-loud runs/lease heartbeat/PII boundary/dead tasks/payload caps/replay harness/metrics; benchmark variance waived; p99.9 unmeasured), `STO-003` (compaction engine, migration 0024 renumbered from 0022; three review rounds; compile check pass), `ING-002` (bounded deduplication contract, no migration), `ING-004` (receipt v2/v1 compatibility adapter, no migration), `STO-004` (hybrid event reader, no migration, head 24), `ING-003` (admission control/quotas/bounded decompression, no migration), `RES-001` (role-selectable processes and resource budgets, no migration, head 24), `DUR-003` (segment dirty-user durable adapter, no migration), `SDK-001` (SDK conformance vectors/client updates), `DUR-005` (consumer queue adapters over ops.tasks with bridge/reclaim/drain and durable flags default legacy, no migration, head 24), `STO-006` (leveled compaction and late-event reseal, migration 0025, head 25), `ID-001` (identity core UUIDv7 ids/merge groups/rebuildable projections, migration 0026 renumbered from branch 0025, head 26), `STO-005` (partition backfill with verification and retention holds, migration 0027 renumbered from branch 0025, head 27), `SEG-005` (snapshot service and transactional static identity moves, no migration), `RES-002` (weighted fair admission, query guards and backpressure, no migration), `SEG-004` (due-time expiry scheduler and fenced reconcile, baseline SQL folded), `ANA-001` (DataFusion analytics engine and block/PG providers, no migration), `LIFE-004` (backup/restore/PITR drill harness, workflow, runbook, PG18 drill artifact), `LIFE-001` (compaction scheduler with rate limits and headroom guard, no migration), `OBS-001` (observability metrics/tracing/readiness and ops fixtures, no migration), `ANA-005` (bounded analytical query endpoint with admission, cancellation, cache and limits, no migration), `WF-002` (journey durable workflow runtime adoption and parity oracle, schema folded into baseline), `STO-007` (retention lifecycle and expiry with policies, legal holds, jobs, ledger and metrics, schema folded into baseline), `INT-001` (unified side-effect ledger schema/runtime with durable tasks, idempotency, reconciliation, dispositions, redaction and metrics, schema folded into baseline), `ANA-002` (projection model/runner with freshness, rebuild, late events, erasure/retention hooks and flag wiring, schema folded into baseline), `STO-008` (block-aware customer erasure with tombstones, copy-on-write block rewrites, derived purge, export removal, evidence ledger and verification scan, schema folded into baseline), `SEG-002` (columnar/DataFusion segmentation strategy over blocks with pushdown and SQL fallback flag), `LIFE-002` (retention lifecycle gaps: projection expiry, skipped reasons and operator runbook on top of STO-007), `ANA-003` (event_volume_hourly trigger rollup replaced by projection read adapter with rollback flag and rebuild helper), `ANA-004` (dashboard usage/overview view adapters with QueryMeta freshness and legacy rollback flag), `INT-002` (delivery channel sends bridged/dispatched through side-effect ledger with dispatch-time consent gating and cutover flag), `INT-003` (connector deliveries and outbound webhooks bridged onto ledger, OAuth state single-use and public URL validation, cutover flag), `INT-004` (provider capability matrix and central retry decision with capability tests), `SEG-006` (segmentation cutover facade with shadow comparison, rollback and dirty drain gate), `REL-001` (fault-injection harness, automated subset and coverage matrix), `EXP-005` (Tantivy-in-PostgreSQL harness; measurement deferred, provisional SRCH-002 input), `EXP-006` (Roaring bitmap cost harness; measurement deferred, SQL/columnar default provisional), `SRCH-002` (embedded immutable search segments with manifest, configured-field query API and rebuild), `SRCH-003` (search segment incremental/merge/erasure/rebuild lifecycle), `SRCH-004` (search API adapter with fallback and freshness), `LIFE-003` (erasure verification scanner, evidence and completion boundary), `PROD-001` (per-capability compatibility adapter flags, endpoint coverage and contracts), `PROD-002` (dashboard migration page/state contract guard, no visual changes), `PROD-003` (F1-F16 parity gate manifest, divergence ledger and upgrade validation procedure), `LEG-001` (legacy event-volume rollup read-path removal and deletion guard), `LEG-002` (legacy queue drain verification tooling and removal checklist), `LEG-003` (legacy segment oracle archived, planner sole new path documented), `LEG-004` (embedded DDL file removed and legacy rollup table dropped), `SEG-003` (experiment-gated Roaring-style bitmap strategy helpers), `SEC-001` (security validation fixtures/guards and findings register), `OPS-001` (operational runbooks, SLO validation map and readiness guard), `PERF-001` (end-to-end HTTP capacity benchmark harness; measurement deferred), `PERF-002` (behavior-preserving search query optimization + optimization log), `SCALE-001` (virtual shard routing prototype and sharding threshold), `ACC-001` (final acceptance report and completion guard; final verification deferred) |
| In review | 0 | None in graph (only `pending`/`completed`); `DUR-004`, `SEG-001` and `WF-001` independently approved after review/fix iterations |
| Pending | 0 | Ready tasks listed below; experiment-gated defaults remain provisional by design |
| In progress | 0 | Graph status flips only after integration/verification |
| Blocked | 0 | Gated tasks have unmet `depends_on` only |

**Validated:** 80 tasks, no missing dependencies, no cycles, max depth 17. `CORE-004` completed
and integrated (SQL drain at `c8278b9` + Low-note fixes at `b422bb9`) unblocks `STO-001`,
`ING-001`, `DUR-001` and `SRCH-001`; `FMT-005` completed at `12bfca5`; `EXP-002` completed and
integrated at `69fa70c`, unblocking `FMT-002`; `EXP-001` completed and integrated at `ea360ea`
(provisional DataFusion retained; Rust integration gate open, `ANA-001` gated on the gate);
`EXP-007` completed and integrated at `8342023`, unblocking `DUR-002`; `STO-001` completed and
integrated at `c3c4a1c`, unblocking `ING-001`; `DUR-001` completed and integrated at `88c4dd8`
with review fixes at `d15b664` (migration 0017), unblocking `DUR-002`, `DUR-004`, `DUR-005`
and `RES-001`; `FMT-002` completed and integrated at `f1e9db2`, unblocking `FMT-003`,
`FMT-004` and `STO-002`; `BASE-002` completed and integrated at `b925ccf`, unblocking
`ID-001` and `SEG-001`; `SRCH-001` completed and integrated at `302a1f6`/`e6fd99b`
(migration 0018); `DUR-002` completed and integrated at `ae1fb63` (migration 0019, chain
head 19); `EXP-008` completed and integrated at `d31eb2d` (provisional 3-run single-host
backup/PITR/restore baseline, 73/73 checks, RPO/RTO docs updated), unblocking `LIFE-004`.
`ING-001` integrated at `e735ae3`/`eb231c8` and independently re-approved (unified chunked
ingestion behind endpoint flag; legacy default preserved); `FMT-003` integrated at `f314a59`
(migration 0020 block manifest + crash-safe visibility) and `FMT-004` integrated at
`82331fd` (migration 0021 promoted property columns and reader evolution; renumbered from
0020), both independently approved; migration chain head is now 21 and `STO-002` is
unblocked. `EXP-003` integrated at `f477fee`/`a9ba786`/`4f3dafa` and independently approved
(authoritative quiet-host run `20261231T192823Z`, 147/147 checks, 26/26 tests, all 12
`total_ms` spreads <20%; pre-registered rule recommends per-column chunks; wide projection
~17–18% slower and storage +0.55%; OQ-06 owner decision pending; EXP-004 measured separately
(see EXP-004 entry); no
production layout change, no migration). `EXP-004` integrated at `587b918`/`712d1a9` and
independently re-approved after one review/fix iteration (authoritative clean run
`20261231T181339Z`: 435/435 checks, 19/19 tests, 5/5 fault scenarios; reference 91.0
compressed/94.6 block-direct DB B/event, hybrid job WAL 3198.5 B/event, promoted columns
+1.72 B/event (1.92%), 2× compaction headroom sufficient / 1.3× insufficient;
`row_log_1m_reference` WAL spread 23.24% >20% disclosed as an owner-visible waiver with all
runs retained; failed attempt 1 disclosed/not cited; OQ-05 owner default decision pending; no
production code, no migration). `STO-002` integrated at `39e404d`/`4f8cbc9` and independently
approved (audit confirmed FMT-003's `BlockRepo`/`PgBlockRepo` already met transactional
store/fetch/supersede with read checksum/size verification; added corrupted-bytea/no-partial-read
and `MAX_BLOCK_BYTES` guard tests plus a 1/16/64/128 MiB PostgreSQL 18 large-block benchmark:
20/20 writes, 60/60 reads, per-operation bounded-heap assertions, artifact
`benchmarks/results/STO-002/20261231T203519Z/` hashes 13/13; residual whole-block `load_block`
and pool-buffer retention memory cost is disclosed and escalated to STO-004/resource-management
follow-up; no production code or migration change; migration head remains 21; `STO-003` and
`STO-004` unblocked). `DUR-004` integrated at `d6179c4`/`ff110f4`/`5693c8d` and independently
approved after two review/fix iterations (journey signals/waiters/timers on DUR-001 durable
`ops.tasks`/`ops.outbox` with lease fencing, legacy-default flag and drain rollback; no
migration, head remains 21; 22 `durable_journeys` tests and goal-branch engine/storage/app/
testkit/migrator suites, clippy, SQL-boundary and dependency checks pass; batch settlement,
deadline-preserving retries, dead-task non-resurrection, skip-locked dead-legacy reclaim,
stale-lease fencing and error sanitization fixed in review). `SEG-001` integrated at
`c4c1f9b`/`b3e7b8b`/`94593d9` and independently approved after two review/fix iterations
(rule AST compiler/logical plan and PostgreSQL planned evaluator, migration 0022 per-segment
planner mode, differential oracle 34 compatibility + 83 literal-golden cases, per-segment
rollback, observability metric; goal-branch domain/engine planner/storage/testkit/migrator/app
suites, clippy, SQL-boundary and dependency checks pass; migration head was 22). The
historical generic WF-001 prototype integrated at `ad5692c`/`706477b`/`dc850f7`/`cadda1a`
and was independently approved (durable
versioned workflow runtime; migration `0023_workflow_runtime.sql` renumbered from branch
`0022`; fail-loud runs, lease heartbeat/concurrent activity dispatch, PII stripping boundary,
dead-task handling, 65,536-byte payload caps, testkit replay harness, staged metrics/correlation,
hash-chained audit; branch benchmark `20270101T060857Z` with >20% variance waiver and p99.9
unmeasured; goal-branch migrator/testkit/storage/engine/app suites, clippy, SQL-boundary and
dependency checks pass; combined migration head now 23). The pre-existing unrelated
`journey_recovery` failure was reproduced unchanged on the integrated goal head and is
recorded below. Ready tasks now include `EXP-005`, `EXP-006`, `STO-006`, `ANA-001`, `ANA-002`, `LIFE-004`,
`ING-003`, `ING-004`, `DUR-003`, `DUR-005`, `RES-001`, `ID-001` and `INT-001`; `EXP-005` and
`EXP-006` remain open experiments (`SRCH-002` and `SEG-003` gated accordingly).

## Completed tasks and evidence

- **GOV-001** — Owner decision gate. Evidence: [`evidence/GOV-001.md`](evidence/GOV-001.md).
  Recorded architecture approval; OQ-01 deployment-scoped default; OQ-02/OQ-09/OQ-11
  documented defaults; OQ-03 explicitly deferred to `BASE-001`/`PERF-001` measurement.
- **BASE-001** — Reproducible baseline environment and current baseline. Evidence:
  [`evidence/BASE-001.md`](evidence/BASE-001.md); run artifacts
  `benchmarks/results/BASE-001/20261231T094230Z/` (historical artifact or harness removed; not current evidence);
  classification baseline.md §7 (historical artifact or harness removed; not current evidence).
  Disposable PostgreSQL 18 helper under `bench/postgres18/`; `bench/v0.1`, `bench/sdk-pipeline`
  and `bench/scale` executed with raw logs stored; 25/33 historical numbers reproduced within
  ±30%, 8 marked unreproduced with deltas.
- **CORE-001** — Canonical event model and versioned domain contracts. Evidence:
  [`evidence/CORE-001.md`](evidence/CORE-001.md). Pure `EventEnvelope`/`RuleAst`/`CanonicalJson`
  types; determinism, bounds and server-owned field rejection covered by 13 RED→GREEN tests.
  Workspace check and clippy pass.
- **FMT-001** — Canonical event encoding and schema versioning. Evidence:
  [`evidence/FMT-001.md`](evidence/FMT-001.md). New pure `open-engage-formats` crate:
  `EventCodec`/`EventCodecV1` v1 wire layout with checksum, version dispatch, strict canonical
  envelope decode, 64 KiB record/32 KiB property bounds (enforced on encode and decode, with a
  bounded serializer) and tenant-field rejection; 10 RED→GREEN contract/property tests including
  unicode, extreme floats and 200 generated envelopes.
  Legacy `content_hash v1` incompatibility explicitly versioned/deferred per spec §15.
- **MIG-002** — Single versioned migration chain. Evidence:
  [`evidence/MIG-002.md`](evidence/MIG-002.md). Replaced the embedded 2,769-line DDL and duplicate
  framework migration files with 15 immutable checksummed SQL migrations under
  `crates/migrators/migrations/`, a dedicated-connection advisory-lock runner with bounded
  timeouts and transactional/nontransactional modes, fail-closed legacy/framework adoption with
  frozen pre-MIG-002 fixtures, ledger-derived `/readyz` readiness, and CLI exit-code/disabled
  command hardening. Integrated onto the goal branch at `3ea4605`; independent review approved
  after fixing the 10-row `governance_roles` adoption prefix regression and adding the
  `migrators` dependency guard.
- **FMT-005** — Row-log schema evolution and partition policy. Evidence:
  [`evidence/FMT-005.md`](evidence/FMT-005.md). Additive migration 0016 adds
  `events.partition_policy` and append-only `events.partition_maintenance_log`;
  `PartitionMaintenance::ensure_horizon` pre-creates daily partitions, bound-verifies existing
  children, drains bounded DEFAULT rows, and alerts/audits from final DEFAULT state; bounded
  `drop_expired` skips non-partitions/misbounded children and reuses rollup cleanup. Expand/
  contract migration documented with OQ-13/STO-005/LIFE-003 hold gates. Integrated at
  `12bfca5`; independent review approved after final-state alerting and bound-verification fixes.
- **CORE-004** — Repository architecture foundations: storage traits, crate/module boundaries,
  role flags. Evidence: [`evidence/CORE-004.md`](evidence/CORE-004.md). Object-safe
  `EventStore`/`EventReader`/`ProjectionStore` traits + adapters and role flag stub
  (`--role`/`OPENENGAGE_ROLE`) met; foundations integrated at `9c508a0`. Criterion 2 ("no SQL
  outside storage/migrators") completed by the SQL-drain follow-up (`c8278b9`, Low-note fixes
  `b422bb9`): all 73 legacy production SQL sites across 26 files moved into `crates/storage`
  with no new dependency edges; `scripts/legacy-sql-allowlist.txt` is comments only and
  `scripts/check-sql-boundaries.py` reports 0 allowlisted/0 unallowlisted. Role stub
  limitations (non-API roles still start the default framework HTTP listener, worker-centric
  readiness, no analytics tick) are deferred to RES-001.
- **EXP-002** — Block format/compression experiment. Evidence:
  [`evidence/EXP-002.md`](evidence/EXP-002.md); artifacts
  `benchmarks/results/EXP-002/20261231T152428Z/` (historical artifact or harness removed; not current evidence).
  Parquet+Zstd (91.0 B/ev reference vs row-log 1053.7 B/ev, 11.58×; encode 1.73 µs/ev) read as
  default evidence for ADR-003/ADR-004, with calibrated fixed-row-group trade-offs and full
  limitations/errata (invalid duplicate `rg131072` retracted; 244 checks/241 passed/236
  required/0 required failures after exclusion). Integrated at `69fa70c`; independent re-review
  approved `c189b9b` with two Low documentation/regeneration notes recorded in evidence.
  `FMT-002` is now unblocked; no Parquet Rust implementation exists yet.
- **FMT-002** — Parquet block writer/reader with checksums and statistics. Evidence:
  [`evidence/FMT-002.md`](evidence/FMT-002.md). `BlockCodec`/`BlockCodecV1` writes deterministic
  `(occurred_at, event_id)`-sorted Parquet v1 blocks with Zstd, dictionary encoding, page/chunk
  statistics, `open_engage.*` metadata and external whole-block SHA-256; streaming reader has
  projection, inclusive min/max row-group pruning, read bounds, cancellation and `verify`;
  `customer_id` encoded as nullable `Utf8` (domain `CustomerId` is a lossless UTF-8 string);
  `parquet` 60.3.0 writer cannot emit page CRCs (external SHA-256 authoritative; callers must
  `verify` before decode); `zstd-sys` bundled C build accepted as a dependency-policy exception.
  Verified 11 block + 10 event tests, PyArrow 24.0.0 readability and release benchmark
  (100k ×5: 512 B class 94.2 B/ev, 5.11 µs encode / 0.78 µs decode). Integrated at `f1e9db2`;
  independent review approved with non-blocking notes recorded in evidence. `FMT-003`, `FMT-004`
  and `STO-002` are now unblocked.
- **EXP-001** — Analytics engine bake-off. Evidence:
  [`evidence/EXP-001.md`](evidence/EXP-001.md); artifacts
  `benchmarks/results/EXP-001/20261231T162427Z/` (historical artifact or harness removed; not current evidence).
  Python-binding harness on a deterministic 1M-event Parquet fixture; parity PASS for 6 queries
  across DataFusion 56.0.0 / DuckDB 1.5.2 / pyarrow. Latency is provisional (methodology §4
  run-to-run variance); provisional DataFusion retained in ADR-008 with a bounded Rust
  integration gate still open (binary build, PG `TableProvider`, memory limits, cancellation,
  hybrid joins, concurrency, license audit). Integrated at `ea360ea`; independent review
  approved with findings addressed in `6922ae1`. `ANA-001` remains gated on the Rust gate.
- **EXP-007** — Durable checkpoint commit-order concurrency and fault prototype. Evidence:
  [`evidence/EXP-007.md`](evidence/EXP-007.md); artifacts
  `benchmarks/results/EXP-007/20261231T165716Z/` (historical artifact or harness removed; not current evidence).
  115 scenario runs on disposable PostgreSQL 18.7: bare sequence/xid cursors skipped committed
  work in every run, while row-state claims and snapshot-horizon watermark protocols showed
  0 skipped committed / 0 duplicate effects across 50 runs each with 20 stale/conflict
  rejections each. ADR-007 hybrid recommendation confirmed; wraparound/failover and
  latency/throughput measurements remain untested and disclosed. Integrated at `8342023`;
  independent review approved. `DUR-002` is now unblocked.
- **STO-001** — Event log repository and transactional append API. Evidence:
  [`evidence/STO-001.md`](evidence/STO-001.md). `EventLogRepo::append_chunk` writes dedupe,
  `events.events`, journey signal/connector delivery/job fan-out and segment dirty/epoch
  markers in one caller-owned transaction/savepoint, with deterministic ordering, per-event
  accepted/duplicate/rejected dispositions, winner `event_id` on duplicates, typed sanitized
  errors with explicit retryability, and bounded chunks (250 rows / 512,000-byte estimate).
  No new migration (spec `events.event_log` documented as alias of `events.events`); legacy
  ingestion untouched. Verified with 10 PG18 integration tests + 1 unit test. Integrated at
  `c3c4a1c`; independent review approved with follow-up `46345b8`. `ING-001` is now unblocked.
- **DUR-001** — Durable runtime primitives: outbox, task queue, leases, fencing, timers.
  Evidence: [`evidence/DUR-001.md`](evidence/DUR-001.md). Migration 0017 adds additive
  `ops.outbox` and `ops.tasks` (chain head 17); `TaskQueue`/`Outbox`/`Lease`/`RuntimeConfig`
  provide `FOR UPDATE SKIP LOCKED` claims, same-statement fencing tokens, expiry reclaim,
  timers via `due_at`, capped backoff, max-attempts dead transitions, and transactional
  complete+outbox. Payload validation matches the schema's `jsonb::text` bound and DB errors
  are sanitized. Verified with 14 storage lib tests, 10 PG18 durable runtime tests and 34
  migrator tests. Integrated at `88c4dd8` with review fixes at `d15b664`; independent
  re-review approved. OQ-19 retention/purge, legacy queue adapters and metrics/UI remain
  deferred/disclosed. `DUR-002`, `DUR-004`, `DUR-005` and `RES-001` are now unblocked.

- **BASE-002** — Parity corpus and differential oracle harness. Evidence:
  [`evidence/BASE-002.md`](evidence/BASE-002.md). Frozen corpus v4 (367 cases, SHA-256
  `3d579159…`) with suite split 307 engine / 6 app analytics / 37 DB / 17 HTTP; differential
  oracle with loud divergence/golden/evaluation failures; `wire.json` extended across `/v1`
  endpoint groups; 17/126 routes live HTTP-goldened and dashboard coverage documented as
  storage projections only (no HTML/Inertia page-props goldens). Integrated at `8751aed`,
  `e9f614b`, `a9a04a0`, `b925ccf`; independent re-review approved at `144918f`. `ID-001` and
  `SEG-001` are now unblocked.
- **SRCH-001** — Transactional entity search indexes in PostgreSQL. Evidence:
  [`evidence/SRCH-001.md`](evidence/SRCH-001.md); artifacts
  `benchmarks/results/SRCH-001/20261231T175120Z/` (historical artifact or harness removed; not current evidence).
  Additive migration 0018 creates derived `identity.profile_attributes`/`profile_tags` with
  trigger maintenance and backfill, lookup/directory/identifier indexes, and optional trigram
  indexes only when `pg_trgm` pre-exists; `EntitySearch` with legacy default flag
  (`OPENENGAGE_ENTITY_SEARCH_INDEXED`) preserving the legacy dashboard error contract;
  measured ~2.9–4.0× faster selective attribute equality and ~2.4–5.0× faster directory pages
  at 10k–50k profiles with six >20% variance series explicitly documented as an accepted §4
  deviation. Integrated at `302a1f6`/`e6fd99b`; independent review approved.
- **DUR-002** — Commit-order-safe checkpoint protocol and concurrency tests. Evidence:
  [`evidence/DUR-002.md`](evidence/DUR-002.md). Migration 0019 adds `ops.checkpoints`
  (snapshot-horizon watermark, no bare sequence cursor) and `ops.stream_events`;
  `CheckpointedStream` Protocol B plus Protocol A row-state claims over DUR-001 primitives;
  11 PG18 tests prove late lower-sequence commits are never skipped, rollback atomicity,
  lease fencing, crash replay, seeded interleavings and concurrent CAS winners. Integrated at
  `ae1fb63` after renumbering from 0018 to 0019 (head 19); independent review approved with
  non-blocking notes (caller-supplied snapshot-bound trust, `Debug` stream name, cluster-wide
  `pg_snapshot_xmin` requiring `--test-threads=1`).

- **EXP-008** — Backup, PITR and restore drill baseline. Evidence:
  [`evidence/EXP-008.md`](evidence/EXP-008.md); artifacts
  `benchmarks/results/EXP-008/20261231T182911Z/` (historical artifact or harness removed; not current evidence).
  Disposable PostgreSQL 18 base backup + WAL archive PITR/latest and logical restore of a
  synthetic 156.7 MB dataset (real migrations `0001..0017` plus synthetic `drill.*` tables):
  73/73 checks, PITR RTO median 2.35 s (1.73–2.59 s), latest replay 1.51 s, logical restore
  3.27 s, 0 acknowledged commits lost to target LSN, failure injection (8/8 invalid targets,
  archive gap, missing WAL) passed. Provisional 3-run single-host baseline with >20% spread;
  no offsite/encryption/erasure-key-destruction/readiness/mid-tx/timestamp-target restore;
  production block/manifest restore remains pending M02/M03. Integrated at `d31eb2d`;
  independent review approved with non-blocking notes; ADR-018, failure-model, retention,
  experimental-results and status docs reconciled. `LIFE-004` is now unblocked.


- **ING-001** — Unified ingestion engine: chunked transactions, fast path, outbox side effects.
  Evidence: [`evidence/ING-001.md`](evidence/ING-001.md). Behind
  `OPENENGAGE_INGEST_UNIFIED_ENDPOINTS` (legacy default): bounded chunks, fast path with
  fallback, transactional signals/dirty markers/outbox only in unified path, per-record
  validation/rejection and partial receipts, STO-001-aligned retryability with HTTP 503 and
  `Retry-After`, same-DB transactional KDL vault writes, receipt/chunk telemetry and metrics,
  and shared public-API request caps/single encoding. Initial review findings fixed in
  `a0d74a2`; targeted re-review approved. Integrated at `e735ae3`/`eb231c8`; goal-branch
  verification passed ingestion/migrator/storage/testkit/app suites and boundary/dependency
  checks. Residual separate-Database KDL orphan window and non-blocking notes recorded in
  evidence.
- **FMT-003** — Block manifest schema and crash-safe state machine. Evidence:
  [`evidence/FMT-003.md`](evidence/FMT-003.md). Migration `0020_block_manifest.sql` adds
  `events.event_blocks`/`events.block_manifest` with building/ready/retiring/deleted states
  and supersession; `BlockRepo` provides stage/commit/delete/load/visible_blocks(_in)/epochs,
  read snapshots, bounded reads, epoch advisory locking and row-lock ordering, stable
  retryable errors, and load-time checksum/size verification. Independent review approved with
  non-blocking coverage/hygiene notes recorded. Integrated at `f314a59` (head 20 then);
  goal-branch verification passed migrator/storage/testkit/engine/app suites. `STO-002` is
  unblocked.
- **FMT-004** — Promoted property columns and reader schema evolution. Evidence:
  [`evidence/FMT-004.md`](evidence/FMT-004.md). Migration `0021_promoted_properties.sql`
  (renumbered after integrated FMT-003) adds the versioned promoted-property registry;
  repository registration/activation rejects cross-scope active path overlaps transactionally;
  seal-time extraction materializes selected definitions only and preserves canonical
  `properties`; readers evolve old/new blocks with typed null synthesis, deterministic
  target-order `All` projection, bounds/version validation and loud checksum/schema errors.
  Initial review defects fixed and re-reviewed approved. Integrated at `82331fd`; migration
  chain head 21; goal-branch verification passed formats/migrator/storage/testkit/engine/app
  suites and boundary/dependency checks. Residual DB-level overlap/legacy-bound notes recorded.

- **EXP-003** — Whole-block BYTEA retrieval vs separate column chunks. Evidence:
  [`evidence/EXP-003.md`](evidence/EXP-003.md); authoritative artifact
  `benchmarks/results/EXP-003/20261231T192823Z/` (historical artifact or harness removed; not current evidence).
  Deterministic PyArrow fixture on fresh PostgreSQL 18.7 per run; 5 runs × 11 samples per
  variant; 147/147 checks (130 correctness, 15 failure injection, 2 psql cross-checks),
  26/26 tests; all 12 `total_ms` spread values 2.23–14.03% (<20%, no waiver; minor phase-only
  spreads disclosed). Pre-registered rule recommends **`adopt per-column chunks`** (narrow
  p50 2.35–5.65× lower, transfer 15.76–25.90× less) with wide projection ~17–18% slower,
  wide memory higher, and PostgreSQL bytes +0.55% (64 vs 4 rows). No production layout or
  migration change; OQ-06 owner/ADR-004 decision remains pending; EXP-004 separately measured
  WAL/compaction/headroom (2× sufficient, 1.3× insufficient). Prior runs `20261231T183205Z` (pre-fix) and `20261231T185750Z` (noisy host)
  are kept unchanged and marked superseded. Integrated at `f477fee`/`a9ba786`/`4f3dafa`;
  independent re-review approved with non-blocking notes (§4 scope to `total_ms`, manual
  post-run env append provenance, old run READMEs not self-marked superseded).

- **EXP-004** — Row-log vs block WAL, physical storage and compaction amplification. Evidence:
  [`evidence/EXP-004.md`](evidence/EXP-004.md); artifact
  `benchmarks/results/EXP-004/20261231T181339Z/` (historical artifact or harness removed; not current evidence).
  Reference 512 B fixture, 1M events, 5 fresh PostgreSQL 18.7 runs: direct row-log COPY WAL
  1853.3 B/event, DB 1055.5 B/event; block-direct EXTERNAL WAL 97.3, DB 94.6 (compressed 91.0);
  hybrid steady DB 94.6, job WAL 3198.5 (3403.1 incl maintenance), peak 1.09× pre-job /
  11.26× steady; one-level merge peak 1.60× pre-job (read/write amp. 0.144/0.301), late re-seal
  peak 1.34× (0.146/0.304); **2× headroom sufficient, 1.3× insufficient**; promoted columns
  +1.72 B/event (1.92%, size-only); 435/435 checks, 19/19 tests, 5/5 fault scenarios.
  `row_log_1m_reference` WAL spread 23.24% exceeds methodology §4's 20% rule (r3
  checkpoint/autovacuum noise; excluding r3 2.00%); all runs retained as an owner-visible
  accepted waiver. Failed attempt `20261231T172626Z` disclosed/not cited. Capacity and
  storage-cost models, ADR-003/ADR-004/ADR-018, experimental-results and OQ-05 reconciled;
  no production code or migration. Integrated at `587b918`/`712d1a9`; independent re-review
  approved.
- **STO-002** — Block store repository in PostgreSQL (`BYTEA` + manifest). Evidence:
  [`evidence/STO-002.md`](evidence/STO-002.md); artifact
  `benchmarks/results/STO-002/20261231T203519Z/` (historical artifact or harness removed; not current evidence).
  Audit confirmed FMT-003's `BlockRepo`/`PgBlockRepo` already implements transactional
  store/fetch/supersede, manifest visibility and read-time checksum/size verification; STO-002
  adds corrupted-`bytea`/no-partial-read and `MAX_BLOCK_BYTES + 1` guard tests and a large-block
  benchmark (1/16/64/128 MiB on fresh PostgreSQL 18.7 databases: 20/20 writes, 60/60 reads,
  all checksums/exact bytes verified; medians 128 MiB write 840.14 ms / read 501.85 ms;
  per-operation heap guard passed, 1 MiB write spread 35.7% disclosed). No production code,
  API, dependency or migration change (head 21). Independent review approved; residual
  whole-block `load_block` and SQLx pool-buffer retention memory risk (up to ~6× block retained
  live at 128 MiB; process peak 984.82 MiB heap / 2244 MiB RSS across runs) is escalated to
  STO-004/resource-management follow-up and is not waived. Integrated at `39e404d`/`4f8cbc9`.
  `STO-003`/`STO-004` unblocked; goal-branch verification passed `block_manifest` 7/7,
  benchmark unit tests 4/4, SQL-boundary 0/0 and dependency checks.
- **DUR-004** — Consumer adapter: journey signals, waiters and timers. Evidence:
  [`evidence/DUR-004.md`](evidence/DUR-004.md). Journey signals, event/time waiters and timers
  run on DUR-001 durable `ops.tasks`/`ops.outbox` with `TaskQueue` lease fencing; one-sided
  legacy/durable claims, bounded bridge/drain/reclaim batches, deadline-preserving retries,
  dead-task non-resurrection, skip-locked dead-legacy sweeps, stale-lease `rows_affected`
  fencing and consistent error sanitization. `OPENENGAGE_JOURNEY_RUNTIME_ENABLED` defaults to
  legacy; drain restores legacy rows for rollback. No migration (head remains 21). Independent
  review approved after two review/fix iterations; goal-branch verification passed 22
  `durable_journeys` tests, engine lib 128, storage lib 16, app lib 63, `role_flags` 14,
  `runtime` 9, `audience_lifecycle` 11, `durable_runtime` 10, `parity_db` 1, `workflows` 9,
  testkit 13, migrators 39, clippy, SQL-boundary 0/0 and dependency checks. Integrated at
  `d6179c4`/`ff110f4`/`5693c8d`. The pre-existing `journey_recovery` scheduled-fanout failure
  remains (reproduced on goal head, not caused or fixed here).
- **SEG-001** — Segmentation rule AST and planner (PostgreSQL strategy). Evidence:
  [`evidence/SEG-001.md`](evidence/SEG-001.md). Preserves the frozen `RuleAst` contract (with
  legacy-compatible missing attribute `value` and event-node-only `filters: null` normalization)
  and compiles it to a logical plan plus per-node physical strategy selection; the PostgreSQL
  planned executor shares candidate/consent/event-count/property-filter SQL helpers with the
  legacy evaluator and covers attribute JSONB numeric type/scale parity, consent, event count
  windows/merges/duplicates, and boolean/NOT semantics. Additive migration 0022 adds
  per-segment `planner_mode` (`inherit|legacy|planned`, default `inherit`) with global
  `OPENENGAGE_SEGMENT_PLANNER` default preserved; dirty-reconcile compile failures are isolated
  per segment and lease-fenced; preview remains bounded/read-only and maps invalid input to
  HTTP 422 `invalid_rule`. Differential oracle covers 34 compatibility cases plus 83
  literal-golden cases; explain/metrics
  `openengage_segment_plan_strategy_total{strategy=...}` are side-effect-free/bounded. Optional
  bitmap/columnar/projection strategies remain non-executable hooks, and no benchmark or
  cutover was performed. Independent review approved after two review/fix iterations; goal-branch
  verification passed domain 37, planner+observability 23, engine lib 128, storage 22, testkit
  13, migrators 40, app lib 65, `audience_http` 4 and `runtime` 9 tests plus clippy,
  SQL-boundary and dependency checks. Integrated at `c4c1f9b`/`b3e7b8b`/`94593d9`; migration
  head 22 at that integration.
- **WF-001 (retired prototype)** — Durable workflow runtime (versioned definitions, history, deterministic replay; not shipped in the first-release product).
  Evidence: [`evidence/WF-001.md`](evidence/WF-001.md); benchmark artifact
  `benchmarks/results/WF-001/20270101T060857Z/` (historical artifact or harness removed; not current evidence).
  Immutable revisions/checksums, append-only run history with replay validation, pinned
  definition revisions, durable timers/signals/activities/retries/backoff, tenant-free
  deployment scope per ADR-019, and additive migration 0023 (`workflow.*` schema, renumbered
  from branch `0022`; `journeys.*` unchanged). Review fixes added fail-loud poisoned-run handling
  with tick isolation, activity-handler lease heartbeat with concurrent dispatch, recursive
  exact-key PII stripping before persistence (bounds documented: compound keys, no vault,
  no erasure/retention coupling), dead timer/activity task handling markers, 65,536-byte payload
  preflight, testkit `TestClock`/`DeterministicRng`/`ReplayHarness`, post-commit staged metrics
  and latency histogram, correlation propagation, app activity dispatch disabled until handlers
  exist, and hash-chained audit assertion. Benchmark n=400/series, 60 fresh DBs, 19,600 runs;
  several series >20% spread disclosed/waived at harness maximum, p99.9 unmeasured, debug
  shared-host build. Independent review approved after one review/fix iteration; goal-branch
  verification passed migrators 41 (head 23), testkit 17, storage 22, engine workflow/segment
  integration 67, engine lib 128, app lib 67, app runtime 9 and audience_http 4 plus clippy,
  SQL-boundary and dependency checks. Integrated at `ad5692c`/`706477b`/`dc850f7`/`cadda1a`;
  migration head 23.

## Quality gate results

| Gate | Result | Evidence / notes |
| --- | --- | --- |
| Owner approval of blueprint | **PASS** | `OWNER_APPROVAL.md` (2026-12-31); all ADR statuses updated |
| Blocking owner decisions recorded | **PASS** | OQ-01/02/09/11 resolved; OQ-03 deferred to measurement, not waived |
| Task graph dependency-valid | **PASS** | 80 tasks; parse/dependency/cycle check |
| Documentation links valid | **PASS** | 0 broken internal links at GOV-001 completion; BASE-001 docs/artifacts rechecked 2026-12-31 |
| Production implementation | **IN PROGRESS** | `CORE-001`, `FMT-001`, `BASE-001`, `MIG-002`, `FMT-005`, `CORE-004`, `EXP-001`, `EXP-002`, `EXP-007`, `STO-001`, `DUR-001`, `FMT-002`, `BASE-002`, `SRCH-001`, `DUR-002`, `EXP-008`, `ING-001`, `FMT-003`, `FMT-004`, `EXP-003`, `EXP-004`, `STO-002`, `DUR-004`, `SEG-001` and `WF-001` complete; remaining ready tasks queued |
| Baseline measurements reproduced | **PASS (with caveats)** | `BASE-001` run `20261231T094230Z`: 25/33 historical numbers reproduced within ±30%, 8 unreproduced; disposable PG18 environment documented |
| Required quality gate (`check-quality.sh required`) | **PARTIAL** | `BASE-001` host: pre-existing `cargo fmt --check` drift (12 diffs in `crates/storage`, rustfmt 1.11.0); Clippy, dependency checks, testkit lifecycle and workspace tests (570 passed/0 failed/2 ignored) pass independently; dashboard npm checks skipped (`node_modules` absent) |
| Experiments EXP-001…008 | **PARTIAL** | EXP-001 (Python harness, Rust gate open), EXP-002, EXP-007 and EXP-008 measured (EXP-008 provisional 3-run baseline); EXP-003 and EXP-004 integrated (EXP-003 recommends per-column chunks pending OQ-06; EXP-004 measured WAL/storage/compaction headroom and row-log WAL variance waiver; OQ-05 owner default decision pending); EXP-005/EXP-006 pending; gated defaults stay provisional |
| Legacy removal | **NOT STARTED** | Gated by parity/migration tasks |

## Genuine gaps and blockers (not waived)

1. **Baseline/environment measurements:** `BASE-001` reproduced 25/33 historical numbers
   within ±30% and marked 8 unreproduced (absent historical "before" code state, two read
   p95 outliers, two reporting numbers with no committed harness); OQ-03 SLOs stay
   provisional until `PERF-001`. Pre-existing `cargo fmt --check` drift remains unfixed.
2. **Experiment-gated choices:** OQ-04…OQ-08 remain open/provisional (DataFusion Rust
   integration gate, Parquet/block defaults measured by EXP-002/EXP-004 and pending owner
   OQ-05 decision, column chunks measured by EXP-003 and pending owner OQ-06 decision,
   Tantivy sizing pending EXP-005, bitmaps pending EXP-006); EXP-004 WAL experimentation
   passed correctness with a disclosed >20% row-log WAL variance waiver, EXP-008 measured a
   provisional single-host restore baseline, and EXP-005/EXP-006 are pending.
3. **Open/deferred product/ops decisions:** OQ-10, OQ-12…OQ-20 are tracked in
   [`OPEN_QUESTIONS.md`](OPEN_QUESTIONS.md); none is silently waived.
4. **Large-block read memory:** STO-002 measured whole-block `BlockRepo::load_block`
   memory/copy cost and SQLx pool-buffer retention (up to ~6× block live after drop at 128 MiB;
   process heap 984.82 MiB / RSS 2244.11 MiB across runs); the 256 MiB cap bounds a single block
   but long-lived concurrent reads need explicit pool/streaming follow-up in `STO-004`/
   resource-management. Not a blocker for STO-002's transactional/checksum/benchmark criteria.
5. **Pre-existing journey recovery failure:** `open-engage-engine` `journey_recovery`
   `scheduled_fanout_preserves_snapshot_and_dedupes_replayed_occurrence` fails at
   `crates/engine/tests/journey_recovery.rs:196` (`usr_c` extra vs `usr_a`/`usr_b`); reproduced
   unchanged on the integrated DUR-004 goal head `5693c8d`. It is not caused or fixed by
   DUR-004 and remains a recorded gap, not waived.
6. **Migration/parity:** existing dashboard/product paths are still on legacy architecture
   until their migration tasks complete.

## Resume instructions

1. Read `IMPLEMENTATION_HANDOFF.md`, `OWNER_APPROVAL.md`, this file, and `TASK_GRAPH.yaml`.
2. Recompute ready tasks from completed dependencies; do not bypass acceptance gates.
   Ready tasks include `EXP-005`, `EXP-006`, `STO-003`, `STO-004`, `ING-002`, `ING-003`,
   `DUR-003`, `DUR-005`, `RES-001`, `ID-001` and `INT-001`.
3. Dispatch ready tasks with capacity/disk limits (run `EXP-005` and `EXP-006` sequentially on
   a quiet host), and update evidence files and this status after each completed task.

## Stop condition

Continue executing ready tasks until the approved mission is complete or a genuine external
blocker (missing credential/infrastructure, owner-only decision, or destructive/production
authorization) prevents further progress.

## Final verification (2027-01-01)

- `cargo check --workspace --tests --offline`: pass.
- `cargo test --workspace --tests --offline --no-fail-fast` (disposable PG18,
  single-threaded, debug info off): **110 test targets ok, 0 failed**.
- `apps/openengage`: `npm run types:check` pass; `npm run test:unit` pass
  (27 files / 272 tests).
- Remaining deferred: measured EXP-005/006 + PERF-001/002 runs, populated
  upgrade/rollback and production restore drills, repo-wide `cargo fmt --check`
  drift, clippy gate.


## Pre-release refactor pass 2 (2027-01-01)

> Historical sections above record the original goal-02 implementation at
> `e2653a6`. The pre-release cleanup pass below removed the rollout/compatibility
> flags mentioned there and made the durable/planned/indexed paths canonical.

See [`PRE_RELEASE_REFACTOR_CHECKLIST.md`](PRE_RELEASE_REFACTOR_CHECKLIST.md) for the
persistent inventory, cleanup log, schema diff, independent reviewer findings and
full verification evidence. Summary: formatting + Clippy gates pass; dependency/SQL
boundary guards pass; full workspace + PostgreSQL 18 integration tests pass with
the SDK outbox suite exercised via a psql docker wrapper; dashboard typecheck/unit
tests/build pass; dead compatibility/ledger/bitmap/columnar/facade code removed;
partition deletion is owned solely by the retention lifecycle; durable queue
adapter integration tests added.

### Verification extension (2027-01-01)

- PERF-001 full mixed HTTP artifact: `benchmarks/results/PERF-001/20270101T171235Z/`
  (4,349 accepted requests, 67,052 events, 0 errors, admission override declared).
- Populated upgrade rehearsal and refusal safety check: see
  `docs/operations/upgrade-notes-validation.md` and
  `scripts/migrate-baseline-v1-dev-data.sh`.
- Full LIFE-004 restore/PITR drill: `benchmarks/results/LIFE-004/20270101T171055Z/`
  PASS 32/32.
- Remaining blocker: EXP-005/EXP-006 Python tooling missing and PERF-002 search
  before/after not in PERF-001 mix; owner production sign-off not claimed.

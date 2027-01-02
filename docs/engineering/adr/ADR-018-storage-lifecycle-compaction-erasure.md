> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-018: Storage lifecycle as a first-class subsystem

- **Decision ID / Title:** ADR-018 — Time-window and leveled compaction, late-event re-sealing, retention, block-aware resumable erasure and restore drills
- **Status:** Owner-approved 2026-12-31 (implementation contract)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

Storage lifecycle today consists of event partition creation/drop maintenance, per-table retention jobs and an erasure saga whose vault/key-destruction knowledge covers `identity.pii_vault`, deletion request steps and `key_destruction_ledger` [V: `CURRENT_STATE.md` §4–§6; `TECHNICAL_DEBT.md` TD-07, TD-19]. There is no block manifest, compaction subsystem or block-aware erasure because immutable Parquet blocks do not yet exist; exports are tracked in `analytics.export_jobs`; analytics rollups are trigger-maintained [V: `CURRENT_STATE.md` §4]. The default partition is a safety net whose occupancy blocks new partition creation, and partition maintenance is a best-effort in-process tick [V: `TECHNICAL_DEBT.md` TD-06].

ADR-003 introduces the hybrid log + immutable blocks + manifest, and ADR-004 defines the Parquet format. That shifts lifecycle from simple partition drops to maintaining generations of immutable blocks, handling late events without compaction storms, deleting data by retention policy, erasing a subject across blocks/search/projections/vault, and proving backup/restore. Historical synthetic growth was about 1,124 B/event [H] and compaction has known write/read amplification; restore/PITR is unproven (R-24).

## Problem

How should the platform manage the full lifecycle of event and derived data — compaction/sealing, late-event re-sealing, retention, block-aware subject erasure with vault key destruction, manifest crash safety, and backup/restore verification — as a first-class, bounded, resumable subsystem while preserving the event multiset and never silently losing or retaining data?

## Requirements / constraints

- **Compaction:** time-window sealing (for example hourly/daily, configurable) plus size-tiered merges within a window and leveled merges across levels; closed windows only; bounded batch/cursor; headroom reserve; rate-limited background work.
- **Late-event re-sealing:** late events in a sealed window create a new generation (`superseded_by`), never mutate old blocks; debounce by minimum window age/grace and rate-limit re-seals per window; merge generations to avoid storms.
- **Retention:** policy-driven by partition/block/event type/workspace/data class; drop expired log partitions; delete expired blocks and derived search/projection/export data; public/hot data before its policy expires is never removed.
- **Block-aware resumable erasure:** tombstone and rewrite affected blocks/search segments/projections/exports into new generations excluding/masking the subject, destroy per-subject vault keys, report remote actions/unknowns, record verifiable completion evidence; idempotent after crash/double-complete.
- **Manifest crash safety:** block bytes/checksum + metadata committed/verified before manifest visibility; cleanup only after new visibility; readers use snapshot-consistent manifest view (INV-D2/D3).
- **Backup/restore drills:** backup includes log, blocks, manifests, outbox/runtime, vault/key-destruction state; scheduled restore/PITR drill verifies invariants and consumers without duplicate side effects beyond documented bounds (`EXP-008`).
- **First-class subsystem:** owned lifecycle workers/roles, policies, observability, jobs/run evidence, migration adapters; not ad hoc scripts hidden inside unrelated ticks.
- **PostgreSQL-only default:** blocks in PostgreSQL; optional cold object storage only as an explicit tier; no hidden dependency.

## Alternatives

1. **Current partition-drop/per-table jobs only.** Simple for row storage, but cannot handle immutable blocks, derived search segments/projections or cross-representation erasure; no compaction economics.
2. **Manifest-driven lifecycle subsystem (selected).** Explicit compaction levels/windows, retention policies, erasure saga and restore drills integrated with storage/search/projections/vault.
3. **Daily full-rewrite jobs.** Simple mental model, but enormous write amplification/CPU/locking and poor bounded progress; not viable for large history.
4. **External lifecycle/object-store service (bucket lifecycle, external compaction).** Mature at cloud scale, but makes object storage/service mandatory and splits erasure/keys/backups; optional cold offload at most.
5. **Delete-in-place/mutable blocks or tombstone-only erasure.** Cheaper short term, but mutates immutable data, risks reader corruption and leaves PII readable in blocks/search/exports; violates invariants.
6. **Unbounded immediate re-seal on every late event.** Fashionable event freshness, but causes compaction storms and I/O amplification (R-05).

## Research evidence

- PostgreSQL partitioning and partition detach/drop behavior/DDL locking: https://www.postgresql.org/docs/18/ddl-partitioning.html, https://www.postgresql.org/docs/18/sql-altertable.html.
- PostgreSQL backup/PITR (`pg_basebackup`, continuous archiving, recovery): https://www.postgresql.org/docs/18/continuous-archiving.html, https://www.postgresql.org/docs/18/backup.html.
- Parquet row groups/statistics for rewrite/compaction awareness: https://parquet.apache.org/docs/file-format/.
- LSM-style time-window/size-tiered/leveled compaction principles and late-event amplification analysis summarized in `docs/engineering/research/storage-economics.md`, `docs/engineering/research/compression.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/specifications/compaction.md`, `specifications/retention.md`, `specifications/customer-erasure.md`.
- Repository evidence: `CURRENT_STATE.md` §4–§6; `TECHNICAL_DEBT.md` TD-06, TD-07, TD-19; `SYSTEM_INVARIANTS.md` INV-D2, INV-D3, INV-I3, INV-R3; `RISK_REGISTER.md` R-03/R-04/R-05/R-06/R-24.

## Experimental evidence

- **EXP-002 (executed 2026-12-31; Measured (this goal)):** Parquet+Zstd block format/size evidence referenced by ADR-003/ADR-004; reference 1M compressed blocks 91.0 B/event at 65,536-row groups (see [EXP-002 evidence](../evidence/EXP-002.md)).
- **EXP-003 (executed 2026-12-31; Measured (this goal); quiet-host run `20261231T192823Z`, §4 satisfied):** per-column chunks cut narrow transfer 15.76–25.90× and narrow p50 2.35–5.65×, while wide projection is ~17–18% slower, PostgreSQL bytes +0.55% and 64 vs 4 block rows; recommendation `adopt per-column chunks` pending owner OQ-06/ADR-004 decision; EXP-004 separately measured whole-block compaction headroom (2× sufficient, 1.3× insufficient) and chunk-layout WAL remains unmeasured (see [EXP-003 evidence](../evidence/EXP-003.md), artifact README (historical artifact or harness removed; not current evidence)).
- **EXP-004 (executed 2026-12-31; Measured (this goal)):** 1M reference payload, 5 fresh PostgreSQL 18.7 runs per configuration. Hybrid seal (row log → blocks → cleanup): job WAL 3198.5 B/event, 3403.1 including maintenance, write amp. 5.186, peak 1.09× pre-job / 11.26× steady (row log and blocks co-resident), seal visibility 41.09 s, total 154.35 s; steady DB 94.6 B/event. Level merge (2×65,536 L0 → 1×131,072 L1): read amp. 0.144, write amp. 0.301, job WAL 99.8 B/event, maintenance WAL 98.4, peak 1.60× pre-job; visibility 5.91 s, total 6.31 s. Late re-seal (45,000 base + 45 late): read amp. 0.146, write amp. 0.304, job WAL 100.9 B/event (101,016.96 B/late event), maintenance 100.8, peak 1.34× pre-job / 1.35× steady; visibility 2.23 s, total 2.50 s. **2× headroom is sufficient; 1.3× is insufficient** for the measured merge peak (median requirement 1.600×, worst 1.601×). Daily 1M-row/1,000-late re-seal is **Modelled** only (55.66 s, 101,016,956 B WAL, 22.22× hourly scale), not measured under concurrent ingest. Fault injection passed 5/5 protocol/crash-boundary scenarios at 1,000 rows (building block invisible, delete guard, mid-manifest rollback, post-commit visibility, partial cleanup resume, checksum corruption/delete guard); **435/435 checks passed**, 0 required failures; 19/19 tests passed. See [EXP-004 evidence](../evidence/EXP-004.md), artifact README (historical artifact or harness removed; not current evidence). EXP-004's `row_log_1m_reference` WAL spread is 23.24% (>20% methodology §4 rule; run 3 checkpoint/autovacuum noise documented); all runs retained and accepted as an owner-visible waiver in evidence.
- **EXP-008 baseline (executed 2026-12-31; run `20261231T182911Z`, Measured (this goal), provisional; see [EXP-008 evidence](../evidence/EXP-008.md)):** disposable PostgreSQL 18.7, synthetic 156.7 MB dataset, base backup + local WAL archive PITR/latest/logical restore all passed (73/73 checks; PITR RTO median 2.35 s; 0 acknowledged commits lost to target LSN; missing-WAL and restore-target failure injection passed). Scope: real migrations `0001..0017` plus synthetic `drill.*` tables, single-host local archive, no production block bytes/search segments, no offsite/encryption/erasure key-destruction replay, no timestamp-target restore; 3 runs, >20% spread, no production SLA. Still unmeasured: block-rewrite cost for subject erasure, restore/PITR with production blocks/manifests and RPO/RTO (re-run EXP-008 after M02/M03 with production block/manifest/search bytes), erasure/key-destruction restore evidence (OQ-18), offsite/encryption/retention-expiry/failover drills, cascaded multi-level merges and concurrent ingest/query/compaction, real late-event distributions/debounce/rate limits for re-seal storms, and full-schema storage including dedupe/signals/consumers; whole-block vs column-chunk retrieval is measured by EXP-003 (recommendation pending owner decision). No erasure performance, production RTO/RPO or concurrent-workload timings are asserted beyond the measured single-job figures and documented design limits.

## Selected approach

Adopt a **manifest-driven storage lifecycle subsystem** with jobs, policies and evidence:

### Compaction and sealing

- **Time-window seal:** events in a closed occurrence window (hour/day configurable) are sealed after a grace period and minimum age into immutable Parquet blocks. Seal jobs run in the compaction role with bounded claims/admission (ADR-014).
- **Tiered/leveled merges:** small blocks within a window are merged size-tiered to target block size; across windows/ages leveled merges keep blocks within configured size ratio/level bounds, avoiding unbounded small-block accumulation. Compaction trigger considers only closed windows and respects headroom/rate limits.
- **Protocol:** write block row + checksum/statistics/schema metadata in `building` → verify checksum → commit manifest pointer `ready` (and `superseded_by`/retire old generations) → delete covered source log rows and old block rows in bounded batches after visibility. Crashes at any point leave old or new state readable (INV-D2); checksum correction/reconciliation jobs detect orphans and resume cleanup idempotently.
- **Late events:** events arriving for a sealed window remain in the log and mark the window dirty. Re-seal is debounced by grace/minimum age and rate-limited per window, creating a new block generation that supersedes prior generations; readers use the visible generation plus post-cutoff log rows. Multiple generations can be merged level by level; no block is mutated.
- **Headroom/rate limits:** compaction reserves temporary disk/WAL headroom, throttles based on backlog/pressure, and stops/fails loudly rather than deleting sources when disk/verification is unsafe.

### Retention

- **Policies:** per data class (raw log/blocks, dedupe, outbox/runtime, projections, search segments, exports, delivery/audit), configurable per event type/workspace/tenant with retention defaults pending OQ-02/OQ-19.
- **Execution:** expired log partitions are dropped; expired blocks are removed through the manifest (`retiring → deleted`) after ensuring no reader snapshot needs them; derived search segments/projections/exports/bitmaps are deleted or expired by registered lifecycle hooks. Partition maintenance pre-creates horizons and alerts on DEFAULT-partition occupancy.
- **Safety:** retention jobs are idempotent, bounded, audited and respect legal holds/erasure evidence; no retention deletion occurs inside ingest acknowledgement.

### Block-aware erasure

- **Saga:** a deletion request tombstones the subject in a durable job, records affected scope, and progresses through resumable steps with checkpoints: mask/remove subject references in log rows per policy; rewrite every affected block generation and search segment excluding/masking subject rows into new blocks/segments, verify checksums/counts, commit manifest supersession, then retire old bytes; remove/mask projection/rollup rows and cached/export artifacts; destroy per-subject vault keys/wrapped values and append key-destruction ledger evidence; report remote provider actions (or `unknown` where capability not verified, ADR-013).
- **Idempotence/completion:** steps are idempotent and resumable after crashes/double-complete; completion evidence records affected blocks/segments/projections, tombstones, key-destruction and remote-action status. Erasure removes only the subject's data and never other subjects' rows (INV-D3).
- **Backups:** key destruction makes encrypted vault values unreadable; backup retention/key-destruction policy and legal wording remain OQ-18. Erasure completeness tests scan live rows/blocks/search segments/exports/projections and verify audit evidence.

### Backup, restore and drills

- Backups/PITR cover PostgreSQL data including blocks, manifests, lifecycle/job state, outbox and audit; per-deployment/shard backup strategy is documented. Scheduled restore drills (`EXP-008`) restore to a disposable environment with synthetic traffic, run invariant/checksum/row-count checks, verify consumers resume without skipping/duplicating beyond documented bounds, and record RPO/RTO measurements and gaps.
- Manifest/lifecycle state is reconciled after restore; orphaned blocks not referenced by manifest are cleaned idempotently; superseded/incomplete generations never become visible.

## Rejected approaches and why

- **Partition drops/per-table jobs only:** insufficient for blocks, derived stores and cross-representation erasure.
- **Mutable blocks / delete before manifest commit:** breaks immutable readers and crash safety (INV-D2/D3); rejected.
- **Tombstone-only or vault-only erasure:** leaves PII readable in blocks and derived representations; violates INV-I3 and product privacy promises.
- **Unbounded immediate re-sealing:** compaction storms and write amplification; rejected in favor of debounce/rate limits/generations.
- **Mandatory external lifecycle/object store service:** hidden dependency and split erasure/keys; optional cold tier only.
- **No restore drills:** unverified backup/restore is an assumption, not a recovery plan (R-24).

## Correctness implications

Manifest atomicity, checksums, multiset reconciliation and fault-injection tests enforce INV-D2/D3 across crashes. Retention removes only expired policy data. Erasure is idempotent, resumable and complete across every registered derived representation, vault keys and remote-action reporting; property tests verify other subjects remain intact. Readers use one snapshot's visible manifest and never see a retiring/incomplete generation. Backup/restore drills prove recoverability (INV-R3) and expose gaps rather than assuming backups work. Errors fail loudly; partial cleanup is resumed, never reported complete.

## Performance implications

Compaction/sealing/erasure are read-modify-write workloads adding CPU, I/O and WAL and temporarily double affected storage; they run in a bounded role process with rate limits and headroom reserve so ingest/delivery stay ahead (R-03). EXP-004 measured at reference payload: hybrid seal job WAL 3198.5 B/event (write amp. 5.186; total incl maintenance 3403.1), one-level merge read/write amp. 0.144/0.301 with job WAL 99.8 B/event and peak 1.60× pre-job, and late re-seal (45 late/45k) read/write amp. 0.146/0.304 with 100.9 B/event job WAL and peak 1.34× pre-job; 2× headroom is sufficient, 1.3× insufficient. Hybrid sealing needs co-residency headroom (11.26× steady DB) before source cleanup. Late-event re-seals are debounced/rate-limited per window, and leveled generation merges collapse small blocks; daily re-seal cost is Modelled from the hourly measurement and concurrent workload remains unmeasured. Retention partition drops are cheap; block deletion is manifest/metadata work. Erasure of large subjects/blocks is expensive by nature and bounded/progressively reported. Ordered/manifest scans benefit from indexes on window/state; measured single-job timings are in the evidence, not guarantees for concurrent production workloads.

## Storage implications

Lifecycle is where storage economics are realized or break: compressed block bytes, temporary merge/erasure generations, WAL, manifest/history, orphan cleanup, derived search/projection bytes, backups and restore copies all hold headroom. EXP-004 measured reference 1M steady block/hybrid storage at 94.6 B/event (91.0 compressed + ~3.5 PostgreSQL overhead) versus direct row-log COPY 1055.5 B/event (excludes dedupe/signals/consumers); hybrid steady is 91.58% below the historical 1,124 B/event baseline, but hybrid temporary co-residency peaks at 11.26× steady and one-level merge peaks 1.60× pre-job. Provision 2× headroom for merges (1.3× is insufficient); model headroom for peak rewrite plus one-block growth and separate co-residency if row log and blocks share a volume. Daily late re-seal cost is Modelled (55.66 s, 101,016,956 B WAL per 1M rows/1,000 late) rather than measured. Retention policies reclaim expired partitions/blocks/derived rows; optional cold offload could reduce primary storage later (OQ-10). Superseded block bytes remain until readers drain and retirement commits. Backup storage/replicas are counted in cost model; key destruction/backup policy constrains retention design; erasure rewrite cost remains unmeasured; restore storage (`EXP-008`) is a provisional synthetic baseline and production block/manifest restore remains unmeasured. EXP-003 measured per-column chunks cutting narrow p50 2.35–5.65× but making wide projection ~17–18% slower (+0.55% storage, 64 vs 4 rows); layout awaits owner decision.

## Operational implications

The compaction role surfaces backlog, oldest unsealed window, late-event re-seal rate, checksum/orphan findings, disk/WAL headroom and failed generations; lifecycle workers surface retention jobs, erasure step progress/blocked reasons, remote unknowns and last successful backup/restore drills. Operators configure policies/grace/rate limits/headroom, run dry-run planning for destructive jobs, and have runbooks for disk pressure, corrupt blocks, stuck erasures and restore. Alerts fire before headroom exhaustion; compaction/retention pause under pressure without dropping acknowledged data. Audit/evidence retention meets compliance decisions (OQ-18/OQ-19).

## Migration implications

Lifecycle starts with row retention/partition maintenance and the existing vault erasure saga as-is. As blocks/search/projections are introduced, register each derived representation in the lifecycle registry and extend erasure/retention hooks before enabling it by default. Backfill historical partitions into blocks or expire them per OQ-13 while old retention jobs stay behind adapters. Dual-run/reconcile old vs new retention/erasure jobs; do not remove legacy jobs/tables or embedded erasure steps until block-aware completeness tests, restore drills and cutover gates pass (ADR-022). Lifecycle job tables/policies are added via the single migration chain (ADR-017).

## Risks

- **R-03:** compaction write/read amplification competes with ingest; bounded role/batches/headroom.
- **R-04:** manifest/cleanup crash bug loses/duplicates data; fault injection, checksums, snapshot readers.
- **R-05:** late-event re-seal storm; debounce/rate limits/generation merging.
- **R-06:** erasure misses blocks/derived stores/exports/remote actions; registry, completeness tests, evidence.
- **R-07:** disk/WAL/IO pressure on single PostgreSQL; headroom/logical role budgets.
- **R-24:** restore/PITR baseline measured on disposable PostgreSQL with synthetic tables (EXP-008, 2026-12-31, provisional); scheduled production drills/offsite erasure-aware restore still required (OQ-18).
- **R-14:** lifecycle jobs exhaust disk/memory; admission/quotas/backpressure.
- **OQ-02 / OQ-18 / OQ-19:** retention defaults, erasure SLA/backup wording, audit/ledger retention unresolved.

## Reversal strategy

Blocks and derived lifecycle state are immutable/additive while source log rows are retained until manifest visibility and reconciliation; disabling compaction or re-sealing per class/window leaves log data authoritative and readable. Retention/erasure flags can be paused per policy (never un-complete an erasure). Manifest transitions retain old generations until retirement, so a faulty new generation can be superseded/rolled back via manifest if old bytes are still present. Once sources/old generations are physically deleted, rollback depends on backup/PITR (baseline drill on synthetic tables in `EXP-008`; production block/manifest restore still required). Erasure is intentionally irreversible; reversing it requires restoring a backup under the documented key/backup policy, which is why legal/backup wording (OQ-18) must be approved before enabling destructive steps.

## Remaining uncertainty / open questions

- **OQ-02:** default/maximum retention per data class.
- **OQ-18:** erasure completion SLA and backup key-destruction policy, including restored backups.
- **OQ-19:** audit/delivery ledger retention requirements.
- **OQ-10 / OQ-13:** optional cold tier need and how much legacy history to backfill vs expire.
- Compaction level ratios, target generation count, grace/debounce and per-window re-seal rate limits; EXP-004 measured one merge step and one hourly late window, not cascaded or concurrent workloads.
- Backup cadence/topology, acceptable RPO/RTO per deployment tier and restore of blocks/manifests (`EXP-008`).
- Erasure performance on very large subjects and whether auxiliary subject indexes in block statistics/manifests are needed.
- Final block/row-group/Zstd/promoted defaults (`OQ-05`); owner decision on EXP-003 per-column chunks (measured recommendation: narrow p50 2.35–5.65× lower, wide ~17–18% slower, storage +0.55%); full-schema storage including dedupe/signals/consumers remains unmeasured.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §5, §14, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-D2, INV-D3, INV-I3, INV-R3, INV-R4
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-018
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-03, R-04, R-05, R-06, R-07, R-14, R-24
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-02, OQ-10, OQ-13, OQ-18, OQ-19
- Related ADRs: [ADR-003](ADR-003-hybrid-log-and-columnar-blocks.md), [ADR-004](ADR-004-parquet-block-format-zstd.md), [ADR-009](ADR-009-projection-rollup-framework.md), [ADR-010](ADR-010-search-architecture.md), [ADR-013](ADR-013-unified-side-effect-ledger.md)
- Specifications: `docs/engineering/specifications/compaction.md`, `specifications/retention.md`, `specifications/customer-erasure.md`, `specifications/failure-model.md`, `specifications/storage-economics.md` (if present under research)
- Benchmarks/models: `docs/engineering/benchmarks/storage-cost-model.md`, `benchmarks/experimental-results.md` (`EXP-002`/`003`/`004`/`008` completed)
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`

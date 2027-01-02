> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# LIFE-002 — Retention policies per data class and lifecycle jobs

- **Milestone:** M10
- **Priority:** high
- **Owner role:** database-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** STO-007, ANA-002
- **Referenced ADRs:** ADR-018 (`docs/engineering/adr/ADR-018-storage-lifecycle-compaction-erasure.md`), ADR-008, ADR-015
- **Referenced specifications:** `docs/engineering/specifications/retention.md`, `docs/engineering/specifications/analytics-engine.md`, `docs/engineering/specifications/compaction.md`
- **Estimated complexity:** M

## Objective
Implement retention as a first-class tested subsystem: per-data-class retention configuration applied via durable, fenced lifecycle jobs, with documented backup/audit/export/delivery interactions and verified unrecoverability from app paths.

## Existing components affected
- `crates/storage/src/security/retention.rs`, `crates/engine/src/security/retention.rs` (existing per-table retention jobs)
- `crates/storage/src/maintenance.rs`, `crates/engine/src/maintenance.rs` (partition maintenance/drops)
- `apps/openengage/src/app.rs` (`maintain_partitions`, security worker tick)
- `analytics.export_jobs`, `events.events` partitions, `events.ingest_dedupe`, projections from ANA-002, search segments (SRCH-003), delivery ledgers, audit log
- `apps/openengage/resources/js/pages/Dashboard/Usage.tsx`/`Privacy.tsx` where retention config/status surfaced

## Expected new components
- Retention policy configuration model/schema per data class (raw log, blocks, dedupe, outbox/signals, projections, search segments, deliveries, audit, exports, etc.) with defaults/maxima per OQ-02.
- Durable lifecycle job runner (DUR-001 tasks/leases/fencing) driving partition drops, block expiry via manifest state machine, projection/segment expiry, table cleanup.
- Retention audit/evidence records and operator-facing config validation.
- Retention runbook/config docs and interactions section with backup/restore.

## Scope (what must be built)
- Define data classes and per-class retention config (default + max from OQ-02 or explicit provisional defaults marked configurable).
- Implement idempotent lifecycle jobs: drop expired log partitions, delete expired blocks through manifest states (ready -> retiring -> deleted), expire projections/segments/dedupe/signals/deliveries/exports/audit per policy.
- Ensure erasure ordering respected and retention never deletes data inside active segment windows/erasure-in-progress; coordinate with STO-007/STO-008.
- Backup/retention interactions documented: expired data may persist in backups per retention/backup policy; restore caveat documented.
- Audit/export/delivery retention rules documented (OQ-19).
- Verify expired data is unreachable via app paths (queries/manifest/segments), not just disk freed.
- Job resumption/fencing tests.

## Explicit non-goals
- No erasure saga changes (LIFE-003); no new compaction algorithms (STO-006/STO-007).
- No object-storage cold tier implementation (optional per OQ-10).
- No backup implementation (LIFE-004 drill).
- No product UI redesign; config exposure minimal/behind existing settings if needed.

## Required interfaces
```rust
pub struct RetentionPolicy { pub data_class: DataClass, pub keep_for: Duration, pub grace: Duration, pub action: ExpiryAction }
pub trait RetentionJob {
    async fn plan(&self, policy: &RetentionPolicy, now: DateTime<Utc>) -> Result<Vec<ExpiryUnit>, LifecycleError>;
    async fn execute(&self, unit: ExpiryUnit, fence: FencingToken) -> Result<ExpiryReport, LifecycleError>;
}
```
Repository: load/validate policy config; enqueue legacy lifecycle job via DUR-001; manifest-aware block expiry; partition drop planner. All state-changing calls require fencing token.

## Data model requirements
- Policy config persisted with class, keep_for, grace, enabled, version, updated_by/audit.
- Lifecycle jobs/tasks use DUR-001 task/lease tables; job progress/resume markers durable.
- Block/partition expiry transitions recorded in manifest/audit; no second copy of block metadata.
- Retention evidence/audit entries link job id, class, units expired, counts/bytes, timestamp.
- Single versioned migration chain; no embedded DDL.

## Correctness invariants
- INV-D3: retention removes only data past documented policy; never removes other data or active windows.
- INV-I3: erasure and retention ordering respected; retention never resurrects/leaks erased data.
- INV-R2 fencing: expired/stale job cannot commit expiry state after lease loss.
- INV-R4: errors surface loudly; no empty-substitute.
- YAML acceptance: per-data-class retention config applied via durable lifecycle jobs; backup/retention interactions and audit/export/delivery retention documented; expired data unrecoverable from app paths; job fencing/resume tests.

## Implementation requirements
- Policy validation: reject negative/zero/invalid defaults; enforce max bounds where OQ-02 defines; provisional defaults loudly documented.
- Jobs idempotent: re-running after crash/partial completion skips already-expired objects and resumes cursors.
- Manifest state transitions atomic per FMT-003; partition drops only when empty/expired and safe with default partition handling.
- Coordinate locking: skip/retry units when erasure in progress or active compaction/segment window overlaps.
- Queries/readers must not return expired data: reader respects manifest/partition cutoff and retention markers; test app-path unreachability.
- Update operator docs with retention config and backup caveats (OQ-19).

## Error handling requirements
- Partial failures report per-unit errors, keep job resumable, never silently mark complete.
- Config invalid/missing fails startup validation loudly or uses documented explicit default with warning.
- Manifest/partition drop failure leaves previous state visible; no partial deletion corruption.
- Concurrent retention vs erasure/compaction conflict resolves via skip/retry with observable reason.

## Concurrency requirements
- Multiple lifecycle workers claim tasks via DUR-001 leases/fencing; same unit not processed twice.
- Retention racing with ingest into expiring partition/window safe (policy boundary based on occurred_at/closed windows); late events handled per retention/compaction spec.
- Retention racing with erasure serialized/ordered per spec; no deletion of tombstoned data records needed for evidence.

## Resource constraints
- Batch sizes and claim limits bounded; partition/block deletion in chunks to avoid long locks/bloat.
- Disk/IO budget through role/resource limits (RES-001/RES-002); no unbounded scans.
- Retention job metadata bounded and pruned with jobs.

## Security requirements
- Retention config changes authorized and audited (INV-I4); tenant/deployment scoping.
- Expired data unrecoverable from application paths; backups caveat documented.
- Audit log retention changes preserve audit integrity verification requirements; no deletion of unexpired audit/erasure evidence.
- No PII in job payloads/logs beyond identifiers required with redaction.

## Migration requirements
- Introduce policy config with documented provisional defaults (OQ-02 open) via single migration; existing per-table retention constants mapped to policies.
- Existing `security/retention.rs` jobs transition behind lifecycle runner; legacy job paths retained until verification then removed by LEG tasks.
- Expand/contract for schema changes; fresh-install vs upgrade parity per MIG-002.

## Observability requirements
- Metrics: retention job success/failure/lag, units expired by class, bytes freed, skipped units by reason, policy config version, fencing rejections.
- Alerts on failed jobs/backlog and near-expiry storage thresholds.
- Audit evidence queryable/exportable for compliance.

## Test requirements
- Unit tests: policy validation, expiry planning boundaries (occurred_at cutoff, grace), class mapping, idempotent planning.
- Integration tests: partition drop, block manifest expiry, projection/segment/dedupe/delivery/export cleanup; config changes; docs examples.
- Failure/fault tests: crash mid-job resumes; stale worker fencing rejection; retention vs erasure/compaction race; expired data not returned by app queries/export.
- Benchmark requirements: lifecycle job throughput/locks measured using methodology; no fabricated numbers.

## Acceptance criteria
- Per-data-class retention config applied via durable lifecycle jobs.
- Backup/retention interactions and audit/export/delivery retention documented.
- Expired data unrecoverable from app paths; job fencing/resume tests.

## Rollback strategy
- Disable lifecycle retention jobs via config/flag; previous data remains (retention is destructive only on explicit execution). Rollback of config version audited; no schema destructive rollback required. Irreversible expiry documented.

## Legacy removal requirements (if any)
- Legacy per-table retention jobs/partition loop replaced after lifecycle parity; removal sequenced through legacy-removal tasks (LEG-002/LEG-001) after PROD-003 gates.

## Review requirements
- architecture: data-class model, job reuse of DUR-001, coordination with compaction/erasure.
- reliability: idempotent resume, fencing, no deletion of non-expired data, unreachability verification, loud failures.

## Known risks
- R-06 (erasure/retention missing derived representations), R-07 (storage economics), R-24 (backup restore interactions), R-10 (migration).

## Blocking questions

- OQ-19 (audit/delivery ledger retention) blocks final compliance defaults.
- OQ-10 (cold tier) out of scope/optional trigger.
- Resolved/deferred 2026-12-31: OQ-02 — documented retention defaults accepted. See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/specifications/retention.md`, `docs/engineering/specifications/compaction.md`, `docs/engineering/specifications/analytics-engine.md`, ADR-018, ADR-008, ADR-015, SYSTEM_INVARIANTS (INV-D3, INV-I3, INV-R2), TASK_GRAPH.yaml LIFE-002.

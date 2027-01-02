> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# LIFE-001 — Compaction scheduler, rate limiting and headroom management

- **Milestone:** M10
- **Priority:** medium
- **Owner role:** storage-engineer
- **Status:** pending (not started; research goal does not execute tasks)
- **Dependencies:** STO-006, RES-001
- **Referenced ADRs:** ADR-018 (`docs/engineering/adr/ADR-018-storage-lifecycle-compaction-erasure.md`), ADR-014, ADR-016
- **Referenced specifications:** `docs/engineering/specifications/compaction.md`, `docs/engineering/specifications/resource-management.md`
- **Estimated complexity:** M

## Objective
Operate compaction safely under production load: fair per-tenant/window scheduling with rate limits, enforced disk headroom reserve, pause/resume, metrics, and no starvation of ingest.

## Existing components affected
- New compaction runtime from STO-003/STO-006 (`crates/storage` block/manifest store, compaction module)
- DUR-001 task/lease primitives (scheduling via task queue)
- RES-001 role-selectable processes and per-role pool/queue budgets
- `apps/openengage/src/app.rs` (worker registration/role startup), `apps/openengage/src/services.rs` (pool/config wiring)
- `crates/engine/src/maintenance.rs` (maintenance jobs/tick patterns)
- `events.block_manifest`, `events.event_log` partitions (compaction targets)

## Expected new components
- Compaction scheduler module (compaction role loop) claiming windows/tasks via DUR-001 with lease/fencing.
- Rate limiter and concurrency budget per compaction worker/level/window; pause/resume control (config + operator command).
- Disk headroom monitor/guard using PostgreSQL database/disk size checks or spec-defined probe; reserve enforcement before starting/pausing compaction.
- Compaction metrics: queued windows, lag, bytes in/out, amplification, headroom, pause state.

## Scope (what must be built)
- Schedule compaction tasks fairly across tenants/windows and levels (avoid one active window dominating); configurable rate limits (bytes/s, blocks/task, concurrency, estimated work units).
- Enforce disk headroom reserve: refuse/pause compaction when free space below configured reserve plus estimated temporary peak; resume when safe or by explicit operator action.
- Pause/resume semantics: operator-configurable and automatic on headroom/backpressure; in-flight task finishes safely or yields via fencing.
- Ensure compaction work runs in `compaction` role/process with bounded pool and yields to ingest (admission/backpressure via RES-001/RES-002).
- Emit metrics for scheduling lag, headroom, pause/resume, rate/amplification; alert hooks.

## Explicit non-goals
- No new compaction algorithms (STO-003/STO-006 own seal/merge/re-seal).
- No retention/erasure jobs (LIFE-002/LIFE-003).
- No automatic cold-tier/object storage offload (optional, not scheduled).
- No sharding changes.

## Required interfaces
```rust
pub trait CompactionScheduler {
    async fn schedule(&self, now: DateTime<Utc>, budget: ScheduleBudget) -> Result<Vec<CompactionTask>, LifecycleError>;
    async fn pause(&self, reason: PauseReason) -> Result<(), LifecycleError>;
    async fn resume(&self, operator: Option<ActorId>) -> Result<(), LifecycleError>;
}
pub struct HeadroomGuard { pub reserve_bytes: u64, pub estimated_peak_bytes: fn(&CompactionTask) -> u64 }
```
Config keys (names per resource-management spec): role budget, max concurrent compaction tasks, bytes/sec limit, headroom reserve bytes/percent, pause flag; pause/resume audited.

## Data model requirements
- Use DUR-001 task rows/lease/fencing for compaction work claims; no bespoke new lease table.
- Persist scheduler pause state/config (app settings or config table) so restart preserves operator pause.
- Headroom/usage snapshots may be metric-only; any persisted state must not become a second source of truth.
- No destructive schema change; additive config/migration via single migration chain.

## Correctness invariants
- INV-D2/D3: scheduler must not start/finish compaction in ways that violate manifest atomicity; pause/crash leaves recoverable state.
- INV-R2 fencing on task claims and state mutations.
- INV-R1 bounded queues/memory/concurrency.
- YAML acceptance: compaction tasks scheduled fairly per tenant/window with rate limits; disk headroom reserve enforced; pause/resume and metrics tested; no compaction work starves ingest.

## Implementation requirements
- Scheduler claims tasks via DUR-001 with fencing; each task commits manifest changes atomically per STO-003/STO-006.
- Rate limiter enforces configured bytes/s + concurrency using token bucket/semaphore in compaction role; does not affect API/ingest workers.
- Headroom guard checks before claiming/starting a compaction unit and during batch loop; if below reserve, pause task safely (checkpoint within STO-006 capability) and emit metric/alert.
- Pause flag visible across restarts; resume requires clear condition (headroom restored or authorized operator resume).
- Fairness: round-robin/weighted selection across eligible windows/tenants within role budget; no starvation of small windows.

## Error handling requirements
- Headroom breach pauses compaction loudly with reason/metric; never crashes or silently ignores.
- Disk usage probe failure fails closed (pause) with explicit error.
- Rate limiter config invalid -> startup/config error, not silent unlimited.
- Task failure follows DUR-001 retry/dead-letter with diagnostics; stale worker committed work rejected.

## Concurrency requirements
- Single/multiple compaction workers safe via task leases/fencing and manifest CAS per STO-003/STO-006.
- Pause/resume racing with claims/ticks is serialized; no task starts after pause commit.
- Fair scheduling state safe under concurrent compaction workers.

## Resource constraints
- Compaction role pool/connections/memory bounded by RES-001; default all-in-one remains bounded.
- Rate limits and batch sizes bounded; temporary disk peak estimated and respected by headroom reserve (R-03).
- No unbounded scan of manifest/windows; schedule queries indexed and paginated.

## Security requirements
- Pause/resume/operator controls require authorized scope and audit chain entry (INV-I4).
- Tenant scoping (deployment default; shared mode per ADR-019) enforced on scheduling/fairness.
- No secrets/PII in compaction task payloads or metrics.

## Migration requirements
- Additive scheduler using existing/new block/manifest schema from STO tasks; no changes to legacy partitions required here.
- Config defaults documented; existing installations get bounded defaults via migration/README update.
- Rollback: disable compaction role/scheduler; blocks/manifests remain valid; pause compaction without data loss.

## Observability requirements
- Metrics: scheduled/claimed/completed/failed tasks, compaction lag/freshness, bytes read/written, amplification ratio, rate limiter settlement, headroom reserve vs available, pause state/duration, per-window fairness counts.
- Alerts: headroom low/paused, compaction lag above threshold, repeated task failures.
- Dashboards/alerts definitions checked in per OBS-001/ADR-021.

## Test requirements
- Unit tests: rate limiter accounting, fairness selection, headroom decision logic, pause/resume state machine/config validation.
- Integration tests: scheduler over DUR-001 claims with fake/manifest fixtures; pause/resume across restart; fencing rejection; multi-worker fairness.
- Failure/fault tests: headroom breach mid-compaction pauses safely; probe failure fails closed; crash/restart resumes; stale worker rejected.
- Benchmark requirements: compaction CPU/IO impact on ingest measured using methodology; rate limits shown to protect ingest.

## Acceptance criteria
- Compaction tasks scheduled fairly per tenant/window with rate limits.
- Disk headroom reserve enforced; pause/resume and metrics tested.
- No compaction work starves ingest.

## Rollback strategy
- Disable compaction role/scheduler via config/flag; pending tasks remain in durable queue or expire per policy; no destructive schema rollback. Operator pause persists.

## Legacy removal requirements (if any)
- None directly; legacy maintenance/partition loops remain until LEG tasks after cutover.

## Review requirements
- architecture: reuse DUR-001/RES-001, role separation, no duplicate scheduling primitives.
- reliability: headroom/pause semantics, fencing, crash safety, ingest protection, loud failure.

## Known risks
- R-03 (compaction amplification/CPU/IO competing with ingest), R-07 (single PG bottleneck), R-14 (resource exhaustion).

## Blocking questions

- Resolved/deferred 2026-12-31: OQ-02 — documented retention defaults accepted, OQ-03 — deferred to BASE-001/PERF-001 measurement; provisional targets. See [OWNER_APPROVAL.md](../../OWNER_APPROVAL.md).


## Evidence / references
- `docs/engineering/specifications/compaction.md`, `docs/engineering/specifications/resource-management.md`, ADR-018, ADR-014, ADR-016, SYSTEM_INVARIANTS (INV-D2, INV-D3, INV-R1, INV-R2), TASK_GRAPH.yaml LIFE-001.

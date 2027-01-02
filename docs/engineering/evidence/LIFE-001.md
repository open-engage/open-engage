> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# LIFE-001 implementation notes

- **Task:** LIFE-001 — Compaction scheduler, rate limiting and headroom management
- **Status:** implementation complete in code-first mode; targeted DB/acceptance suites and benchmarks not run in this pass.
- **Branch:** `desxz/life-001-compaction-scheduler` (base `81eb82e`)
- **Date:** 2027-01-01
- **Owner role:** storage-engineer
- **References:** `docs/engineering/specifications/compaction.md`, `docs/engineering/specifications/resource-management.md`, `docs/engineering/implementation/tasks/LIFE-001.md`, ADR-018, ADR-014, ADR-016
- **Migration head:** **26** — `crates/migrators/migrations/0026_identity_core.sql` (unchanged; no new migration added). Pause state is stored in existing `app.settings`.

## Summary

Implemented the LIFE-001 compaction scheduler in `crates/storage/src/lifecycle.rs` and wired it into the engine/app:

- **Scheduler contract:** `CompactionScheduler` trait (`schedule`, `pause`, `resume`), `HeadroomGuard { reserve_bytes, estimated_peak_bytes }`, `ScheduleBudget`, `CompactionTask`, `LifecycleError`, `PauseReason`, `ActorId`; `PgCompactionScheduler` claims through DUR-001 `ops.tasks` rows of kind `compaction.job` with leases/fencing and activates the existing `ops.compaction_jobs` claim in the same transaction. No new lease table; `ops.compaction_jobs` remains the domain job source of truth.
- **Fair scheduling:** candidates are prepared from eligible `ops.compaction_jobs` rows and ordered by `fair_round_robin_order` across `(window, level, kind)` buckets; per-window/level picks are bounded and counted. Pending tasks for the same job are reused; fresh unique dedupe keys avoid colliding with terminal rows.
- **Rate limiting:** `CompactionRateLimiter` combines a bytes/second token bucket (capacity covers `max_bytes_per_sec` and the largest single-task estimate), max blocks/task, and a concurrency semaphore bounded by `max_concurrent_jobs` and live active jobs. Invalid limiter configuration (zero/out-of-range values) is rejected as `InvalidConfig`/startup config error, never silent unlimited.
- **Headroom guard:** effective reserve is `max(headroom_reserve_bytes, usable_bytes * headroom_reserve_fraction)`. Admission checks reserve plus the guard's estimated temporary peak per candidate; execution re-checks headroom before starting and in-flight sealer deferrals pause the scheduler. Probe failure fails closed (`ProbeFailure` pause + `HeadroomProbeFailed`).
- **Pause/resume:** state is persisted in `app.settings` under `compaction.scheduler.state` (single source of truth; restarts preserve operator pause; `OPENENGAGE_COMPACTION_PAUSED` supplies startup fallback only). Pause/resume transactions are serialized with scheduler/claim advisory locks and append `compaction.scheduler.paused` / `compaction.scheduler.resumed` entries to `app.audit_log` in the same transaction. Operator pause wins over automatic pauses; automatic pauses clear only when headroom/probe is safe. CLI operator controls audit as `user:cli`.
- **Bounded execution:** `PgCompactionScheduler::execute_task` releases unstarted tasks/jobs/windows safely on pause/headroom/probe failure, settles completed tasks as `done`, defers headroom with `HEADROOM_ERROR_CODE`, and fails tasks via DUR-001 retry/dead-letter policy (permanent for manifest-full/corrupt).
- **Config keys/defaults:** `OPENENGAGE_DB_POOL_COMPACTION` (existing role pool budget), `OPENENGAGE_COMPACTION_MAX_CONCURRENT_JOBS` (1), `OPENENGAGE_COMPACTION_MAX_BYTES_PER_SEC` (64 MiB), `OPENENGAGE_COMPACTION_MAX_BLOCKS_PER_TASK` (64), `OPENENGAGE_COMPACTION_HEADROOM_RESERVE_BYTES` (0), `OPENENGAGE_COMPACTION_HEADROOM_FRACTION` (0.1), `OPENENGAGE_COMPACTION_PAUSED` (false). All are parsed strictly in `crates/engine/src/maintenance.rs`; invalid values fail with `compaction_config_invalid: <KEY>`.
- **Role/ingest protection:** the compaction loop runs only in the compaction role/all-in-one against the bounded `compaction_pool()`; rate limits and pauses live inside the compaction worker and do not gate API/ingest workers.
- **Observability:** storage exposes `compaction_task_counts`; `/metrics` adds scheduler task rows by status, paused state/reason one-hot, pause duration, pause/resume events, scheduler task lifecycle/bytes admitted counters, configured rate/concurrency/block limits, headroom floor/effective reserve/usable bytes, and fairness picks alongside existing lag/amplification/headroom metrics. App alerts warn on paused scheduler, dead jobs/tasks, lag, and low headroom using the effective reserve.
- **Operator CLI:** `compaction pause [--reason operator|headroom|probe_failure|backpressure]`, `compaction resume`, `compaction status` in `apps/openengage/src/console/mod.rs`.
- **Planner/compaction helpers:** `CompactionConfig` gains the new validated fields; planner caps merge block selection and re-seal sources by `max_blocks_per_task`; `Compactor` exposes `prepare_jobs`, `reap_expired_jobs_in_tx`, `active_job_count_in_tx`, `activate_job_in_tx` reused by the scheduler.

## Verification

Code-first mode was approved for this pass (prioritize complete implementation, minimal tests/checks):

- `cargo check -p open-engage-storage --offline` — clean.
- `cargo check -p open-engage-engine --offline` and `--tests --offline` — clean.
- `cargo check -p openengage --offline` and `--tests --offline` — clean.
- `cargo test --offline -p open-engage-storage --lib lifecycle::tests -- --test-threads=1` — pure-logic unit tests (token bucket, fairness order, rate limiter validation/block cap, headroom reserve math, pause reason parsing).
- `git diff --check` — clean.

## Skipped checks / residuals

- Full PostgreSQL 18 integration suites (`crates/engine/tests/compaction.rs` live DB tests, scheduler pause/resume across restart, multi-worker fairness, fencing/failure-injection, migrator suites) were updated for compilation/config defaults but not executed in this pass.
- No benchmark for compaction CPU/IO impact on ingest (R-03) was run.
- Token bucket and concurrency semaphore are per `PgCompactionScheduler` instance: within one process tick they bound admissions/executions, while durable concurrency and active-job limits are enforced against PostgreSQL in the claim transaction. Multi-process admission bursts are bounded by the DB active-job count, not a shared in-process bucket.
- Fairness is round-robin across `(window, level, kind)` for deployment-scoped (`tenant_id IS NULL`) jobs, matching the current deployment model; ADR-019 weighted per-tenant fairness is not implemented in this pass.
- Shared registers (`TASK_GRAPH.yaml`, `IMPLEMENTATION_STATUS.md`, `OWNER_APPROVAL.md`), shared specs, other task docs, and benchmarks were not edited.

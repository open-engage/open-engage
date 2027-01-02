> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-012: Temporal-inspired durable workflow execution on PostgreSQL

- **Decision ID / Title:** ADR-012 — PostgreSQL-backed durable execution with versioned definitions, history and deterministic replay
- **Status:** Superseded for the first release; owner-approved historical design decision (2026-12-31)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner approval recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

> **First-release disposition (2027-01-02):** the generic WF-001
> `WorkflowRuntime` described by this ADR was a pre-release prototype with no
> product API or application caller, so it is not part of the first-release
> product. The active customer workflow feature is Journeys, implemented by
> the Journeys API/dashboard and `JourneyRuntimeAdapter` over `journeys.*` and
> shared `ops.tasks`/`ops.outbox`. See the active
> [Journey execution specification](../specifications/workflow-engine.md).
> Historical implementation details remain in [WF-001 evidence](../evidence/WF-001.md).

## Context

Journeys already persist definitions/revisions, runs, waiters, signals (with leases/claims), scheduled fanout progress/members, sweep cursors and goals in `journeys.*` [V: `CURRENT_STATE.md` §4]. Transitions run in an in-process 1-second tick worker sharing one pool with other workers [V: `CURRENT_STATE.md` §2, §6]. The product preserves event/segment/scheduled/on-demand triggers, waits, conditions, splits, webhook/partner steps, goals, re-entry, frequency caps, quiet hours and exit-while-waiting [V: `PRODUCT_CAPABILITIES.md` F5; `FEATURE_PARITY_MATRIX.md` F5].

The platform also needs durable timers, retries, long waits, signals, deterministic replay and versioned definitions for other multi-step operations (imports, erasure, connector flows, side-effect orchestration). Temporal Server offers a mature model and documentation, but running it would introduce another stateful service and database dependency, violating ADR-001. The repository's existing journey runtime and workflow primitives are bespoke and share inconsistencies with other subsystems.

## Problem

How should the platform implement durable, deterministic, versioned workflows and journeys — with timers, signals, activities, retries, leases/fencing, crash recovery and bounded fan-out — on PostgreSQL alone, while preserving journey semantics and migrating the existing runtime without a big-bang cutover?

## Requirements / constraints

- **Temporal-inspired PostgreSQL-backed runtime:** versioned definitions/revisions, run state, append-only history, deterministic replay, timers, signals, activities/tasks, retry policies, leases/fencing (ADR-007); no Temporal Server or separate workflow database.
- **Determinism:** given the same definition revision and recorded history, replay produces the same decisions; time, randomness, UUIDs and external results are recorded/provided deterministically (INV-C5).
- **Immutable definition revisions:** published journey definitions are never mutated in place; runs pin a revision/version. New code/deployments must not break replay of old histories.
- **At-least-once activities with idempotency:** external effects go through the side-effect ledger (ADR-013); ambiguous outcomes become manual dispositions, never blind retries.
- **Preserve journey semantics:** triggers, waits, branches, goals, re-entry, frequency caps, quiet hours, exit-while-waiting, scheduled fan-out using bounded paged snapshots (no full-list loads), identity/segment changes.
- **Bounded resources and crash safety:** workers use leases/fencing; timers/signals claim safely; evaluation/fan-out is paged and rate-limited; readiness/lag observable.
- **Migrate existing journeys** from legacy tables/workers behind adapters with parity and drain gates (ADR-022).

## Alternatives

1. **Temporal Server (or another external workflow service).** Mature durable execution, visibility and SDKs, but adds a mandatory service and database cluster, operational/versioning burden and a second source of workflow state; rejected as mandatory (ADR-023), optional tier only.
2. **PostgreSQL-backed Temporal-inspired durable execution (selected).** Keeps all durable state in PostgreSQL, reuses outbox/leases/fencing/timers (ADR-007), and supports deterministic replay with history. Requires careful history/versioning design and worker bounds.
3. **Current in-process tick workers with per-feature tables.** Already present and simple near-term, but duplicate semantics across subsystems, no generic replay/history/versioning, and scaling/crash semantics vary; kept only during migration.
4. **Simple status table plus cron/queue retries.** Easy for short workflows, but long waits, signals, deterministic side-effect branches, replay and versioning are ad hoc and fragile.
5. **In-memory workflow engine with DB snapshots.** Low database overhead but loses deterministic history/decision fidelity and risks divergence on crash/restart; incompatible with INV-C5.
6. **Pure event sourcing with no versioning discipline.** Replay breaks when code changes; must pair with versioned histories/definitions and deployment rules.

## Research evidence

- Temporal documentation on workflows, deterministic execution/replay, activities, timers, signals and versioning: https://docs.temporal.io/ (workflow and activity concepts).
- PostgreSQL task/outbox, leases, fencing, `SKIP LOCKED`, snapshot information functions as used by ADR-007: https://www.postgresql.org/docs/18/sql-select.html, https://www.postgresql.org/docs/18/functions-info.html, https://www.postgresql.org/docs/18/sql-notify.html.
- Repository evidence: `CURRENT_STATE.md` §2, §4–§6; `TECHNICAL_DEBT.md` TD-16, TD-17; `PRODUCT_CAPABILITIES.md` F5; `FEATURE_PARITY_MATRIX.md` F5; `SYSTEM_INVARIANTS.md` INV-C5.
- Workstream notes: `docs/engineering/research/durable-execution.md`, `docs/engineering/specifications/workflow-engine.md`, `specifications/streaming-engine.md`, `specifications/consistency-model.md`; archived `docs/archive/engineering-research/cards/CARD-006-journey-runtime.md`.

## Experimental evidence

None executed in this research goal. Crash/replay/fencing/fan-out scenario tests and the concurrency test required by ADR-007 (`EXP-007` per experiment plan) must run against live PostgreSQL before implementation milestones are accepted. Active-run replay cost, history growth and scheduling throughput need workload modelling/benchmarks (`benchmarks/experimental-results.md`); no numbers are claimed.

## Selected approach

Adopt a **Temporal-inspired, PostgreSQL-backed durable workflow runtime**:

- **Definitions and revisions:** workflow/journey definitions are parsed and validated into immutable revisions with a stable workflow type/version and explicit inputs. Runs pin the revision ID and history format version; editing a journey publishes a new revision. Compatibility rules govern how running workflows behave across code deploys; in-place semantic changes are forbidden.
- **Run state and history:** each run has current state plus an append-only history of commands/events/decisions (started, signal received, timer fired, activity scheduled/completed/failed, branch chosen, run completed/cancelled). State transitions are deterministic pure functions of `(definition revision, state, history)` where practical. Time, random values, generated IDs and external responses are recorded in history or supplied by deterministic context so replay reproduces decisions (INV-C5).
- **Commands and activities:** a transition emits commands: schedule timer, schedule activity/task, set signal wait, complete/cancel. Activities are leased/fenced outbox tasks with idempotency keys, retry/backoff policies, timeouts and classified outcomes; external calls use the side-effect ledger (ADR-013). Ambiguous outcomes never auto-retry blindly.
- **Timers and signals:** timers are durable rows with `due_at` indexed for claim (ADR-007). Signals are append-only idempotent inbox rows keyed by signal/event ID; duplicate signals are ignored or recorded deterministically. `LISTEN/NOTIFY` can wake workers, polling recovers misses.
- **Concurrency and ordering:** per-run serialization (lease/fence on run ID) ensures one transition committer; per-customer concurrency/frequency caps enforced through durable counters/claims where required. Re-entry, quiet hours and goal exits are evaluated in deterministic transitions using recorded timestamps/policy inputs.
- **Scheduled/segment fan-out:** fan-out creates a durable progress record and pages through a stable snapshot/cursor in bounded batches (extending existing `schedule_fanout_progress`/members ideas); it never loads a full audience at once. Progress and per-member idempotency survive crashes and are rate-limited/fair per tenant.
- **Workers:** role-selectable worker processes claim runs, timers, signals and activities with bounded pools/batches (ADR-014); readiness reflects recent successful progress; stale workers are fenced from committing.
- **Failure/retry:** crashes resume from committed history; transitions are retried idempotently. Retry policies are explicit per activity/step; terminal failures/dead letters/manual dispositions are visible to operators and preserve product behavior.
- **No Temporal Server:** all state, history, timers, signals and outbox live in PostgreSQL; optional external workflow tools are out of the mandatory architecture.

## Rejected approaches and why

- **Temporal Server mandatory:** violates the one-dependency principle, adds cluster operations and a second workflow database; core workflows can be durable in PostgreSQL and external integrations are optional.
- **In-memory workflow execution / fire-and-forget transitions:** loses work on crash and cannot replay deterministically; violates INV-C5.
- **Per-feature bespoke state machines forever:** current debt (journeys, imports, erasure, connectors each reinvent leases/idempotency); consolidates incrementally.
- **Unversioned event sourcing:** replay breaks across deploys and makes history corrupt-looking; versioned definitions/history and replay rules are mandatory.
- **Full-list scheduled fan-out / unbounded worker ticks:** peaks memory and load, duplicates work; paged durable fan-out is required.
- **Blind retries of external activities:** duplicates messages/sends; side-effect ledger and manual disposition govern ambiguous outcomes.

## Correctness implications

Deterministic replay and immutable revisions satisfy INV-C5: the same revision and history produce the same decisions, and recorded non-determinism prevents drift. Fencing prevents stale workers from appending conflicting decisions or side effects. At-least-once task execution requires idempotent local updates and idempotency keys for external effects; ambiguous providers go to manual review (INV-C3, ADR-013). Consent/suppression are checked at dispatch, not only when a workflow reaches a send step (INV-C4). History append/transition commits are transactional; failures surface explicitly rather than silently completing or skipping runs.

## Performance implications

History rows and replay add storage/CPU per run; snapshots/history compaction can bound replay cost for long-running runs, provided determinism and audit requirements are preserved. Timer/signal/run indexes need to support due/ready claims without scanning whole tables. Per-run serialization avoids conflicting transitions but limits single-run parallelism (desired). Scheduled fan-out is paged/rate-limited to avoid load spikes. Workers claim bounded batches and yield fairly across tenants; capacity targets require measurement.

## Storage implications

Run histories, pending timers/signals, activity/outbox rows, per-run snapshots and fan-out progress grow with active/historical runs. Completed-run archival/retention and history compacting/snapshot policies need explicit lifecycle budgets and erasure support (run/history data may contain profile/payload references). Idempotency keys and manual disposition records follow retention/compliance policy. History indexes must be budgeted; partitioning by time/tenant may be needed. No second Temporal database storage exists.

## Operational implications

Operators monitor ready/overdue timers, pending signals, run backlog/age, activity retries, dead letters, replay failures, deterministic-divergence alarms, lease/fencing conflicts and fan-out progress. Deployments require a history/version compatibility policy: old histories must remain replayable or be drained/migrated before code removal. Replay/debug tooling and audit trails are necessary. Worker roles scale independently; missed notifications rely on polling. Manual disposition flows (from ADR-013) need visible operator UI/API.

## Migration implications

Freeze journey semantics with scenario parity tests (triggers, waits, splits, goals, re-entry, frequency caps, quiet hours, exit-while-waiting, scheduled fan-out, identity/segment changes). Implement the runtime behind a journey-execution interface; backfill definitions/revisions, then migrate active runs by controlled export/import with history/timers/signals verified, or dual-run/shadow selected non-side-effecting parts and cut over per workspace/feature flag. Bridge legacy `journey_signals`/`journey_waiters` through the outbox bridge and drain before disabling legacy workers. Preserve in-flight timer deadlines. No big-bang switch; legacy workers remain until parity, shadow agreement, rollback drill and drained queues (ADR-022).

## Risks

- **R-08:** unsafe task/checkpoint semantics; reuse ADR-007 primitives and concurrency tests.
- **R-09:** duplicate/ambiguous side effects from retried activities; unified ledger/manual disposition.
- **R-10:** migration loses or changes in-flight runs; parity, backfill verification, drain gates and rollback.
- **R-14:** history/fan-out load exhausts resources; bounds, admission, cancellation and paging.
- **R-18:** large runtime scope; incremental adoption and small tasks.
- **R-22:** security/OAuth/callback regressions in step execution; adapter tests and security review.
- **R-05:** scheduled fan-out/re-entry storms; rate limits and per-tenant fairness.

## Reversal strategy

The runtime sits behind workflow/journey execution traits; legacy journey tables/workers remain during migration as the fallback. New runs can be routed behind a flag, while old runs stay on the legacy path until migrated or completed. Histories/definitions are exportable; a failed cutover can stop new claims, fence/expire leases, reconcile signals and replay/restore active runs from pre-cutover snapshots. External side effects are protected by the idempotency ledger, not by workflow state alone. Once legacy tables are removed, rollback relies on backups/PITR and forward repair.

## Remaining uncertainty / open questions

- Exact history format, snapshot/compaction rules and replay compatibility policy across code versions.
- How active legacy runs are migrated (export/import vs drain) and the tolerance for timer shifts.
- Retention/compliance policy for histories and idempotency keys (OQ-02, OQ-19).
- Throughput/fan-out sizing and worker packaging (OQ-03, OQ-16).
- Per-tenant workflow fairness/concurrency caps and their defaults.
- Which non-journey subsystems adopt the runtime first and in what order.

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §7, §12, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-C3, INV-C4, INV-C5, INV-R2
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-012
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-05, R-08, R-09, R-10, R-14, R-18, R-22
- Related ADRs: [ADR-007](ADR-007-durable-consumption.md), [ADR-013](ADR-013-unified-side-effect-ledger.md), [ADR-014](ADR-014-resource-management-roles.md), [ADR-022](ADR-022-migration-strategy.md)
- Specifications: `docs/engineering/specifications/workflow-engine.md`, `specifications/streaming-engine.md`, `specifications/integration-engine.md`, `specifications/consistency-model.md`
- Repository evidence: `docs/specs/02-database-schema.sql` (`journeys.*`); `docs/archive/engineering-research/cards/CARD-006-journey-runtime.md`
- Experiment record: `docs/engineering/benchmarks/experimental-results.md` (concurrency/replay tests pending)

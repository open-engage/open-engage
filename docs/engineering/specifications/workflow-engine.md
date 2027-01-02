# Journey execution specification

Status: **Active first-release product path**. This document describes the
customer-facing Journeys feature and its PostgreSQL-backed runtime. It does not
specify a generic workflow-definition API.

The generic WF-001 `WorkflowRuntime` prototype was implemented during
pre-release development, but it has no HTTP, SDK, dashboard, or application
worker caller. It is superseded and is not part of the first-release product.
Its implementation and benchmark evidence remain in the historical WF-001
records. The active workflow experience is Journeys, served by the Journeys API
and dashboard and executed by `open_engage_engine::journeys::tick_with_batch`.

## 1. Responsibilities and ownership

The Journeys subsystem owns journey definitions, immutable revisions, run
state, waiters, signals, goals, and scheduled fan-out progress. PostgreSQL is
the source of truth. Storage is implemented in `crates/storage/src/journeys/`;
`JourneyRuntimeAdapter` uses the shared `ops.tasks` and `ops.outbox` primitives
for durable claims and side-effect coordination.

| Data | Owner | Source of truth |
| --- | --- | --- |
| Journey definitions and revisions | Journeys API / storage | `journeys.journey_defs`, `journeys.journey_revisions` |
| Run state and progress | Journey runtime | `journeys.journey_runs` |
| Waits and incoming signals | Journey runtime | `journeys.journey_waiters`, `journeys.journey_signals` |
| Reached goals | Journey runtime | `journeys.journey_goals` |
| Scheduled audience snapshots | Journey runtime | `journeys.schedule_fanout_progress`, `journeys.schedule_fanout_members` |
| Durable task leases and outbox | Shared durable storage | `ops.tasks`, `ops.outbox` |
| Provider and connector effects | Integration ledger | `integration.side_effects` and related records |

The Journeys runtime does not depend on generic `workflow.*` tables. Fresh
baseline initialization omits that schema. For an existing development
database, stop the old application before running
`scripts/migrate-baseline-v1-dev-data.sh`; the old-checksum-gated upgrade locks
and renames `workflow` to `workflow_legacy` without dropping its tables or
rows. The populated archive rehearsal and schema-only comparison passed on
disposable PostgreSQL 18.7 on 2027-01-02. The release binary reported ready;
the rehearsal did not perform a live Journey read against the archive fixture,
so that behavior remains covered by the existing Journey HTTP and worker tests.
See the [upgrade rehearsal evidence](../../operations/upgrade-notes-validation.md#first-release-generic-workflow-archive-rehearsal-pass).
Sending and webhook actions go through the integration ledger; journey
transitions do not call providers directly.

## 2. Product behavior

The Journeys API and dashboard support journey authoring, validation,
activation, pause, manual trigger, and run inspection. Execution preserves the
product's supported event, segment, scheduled, and on-demand triggers; waits,
conditions, A/B splits, goals, exits, re-entry policy, frequency caps, quiet
hours, and bounded scheduled fan-out. The API contract and dashboard route
inventory remain the authority for exposed operations.

Definitions are versioned. Runs use the journey version recorded when they
start; edits do not silently rewrite an in-flight run. Validation is performed
before activation and enforces the supported node graph and bounded payload
limits.

## 3. Runtime and recovery

The application registers `journeys::tick_with_batch` for worker roles. Each
pass is bounded by the configured claim batch. `JourneyRuntimeAdapter` handles
expired-lease reclaim, durable signal/task claims, and legacy-row bridging that
is still required by the active journey storage contract. The runtime advances
eligible runs, handles waits and scheduled triggers, and records progress in
PostgreSQL so another worker can resume after process failure.

Claims are fenced. A stale worker cannot commit a transition after its lease
has been reclaimed. Retries preserve due-time/backoff policy. Permanent or
exhausted work remains visible for operator review; it is not silently dropped.

Scheduled audience fan-out persists progress and member snapshots in bounded
pages. It does not load a full audience into process memory. Repeated or
restarted ticks must not create duplicate runs for the same scheduled
occurrence or duplicate effects for a journey step.

## 4. Security and side effects

Journey and customer identifiers are validated at the API boundary. Tenant and
deployment scoping follows the platform's existing PostgreSQL ownership model.
Sensitive values must not be written to logs or unbounded history payloads.
Consent and suppression are enforced at effect dispatch, not only when a
journey reaches a send node. Idempotency and ambiguous provider outcomes are
owned by the integration ledger.

## 5. Boundaries and deferred work

The generic WF-001 API (`create_definition`, `publish_revision`, `start`,
`signal`, `cancel`, and generic run replay) is not exposed and is not shipped.
Do not restore its worker as a no-op or treat its historical `workflow.*`
tables as current product storage. Any future generic workflow feature needs a
separate product/API decision, data-ownership model, security review, and
migration plan.

The journey runtime and generic WF-001 runtime are separate systems. Removing
WF-001 must not remove the Journeys API, dashboard, `journeys.*` storage,
`JourneyRuntimeAdapter`, or `ops.tasks`/`ops.outbox` infrastructure used by
Journeys and other durable consumers.

## 6. Verification references

Current implementation and coverage are tracked in
[`implementation/tasks/WF-002.md`](../implementation/tasks/WF-002.md) and
[`evidence/WF-002.md`](../evidence/WF-002.md). Historical generic WF-001
implementation evidence is retained at
[`evidence/WF-001.md`](../evidence/WF-001.md) and explicitly marked as
superseded.

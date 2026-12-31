# Workflow engine specification

Status: **Recommended** (ADR-012). Temporal-inspired durable execution on PostgreSQL; no
Temporal server (ADR-023). Includes migration of existing journey runtime semantics
(PRODUCT_CAPABILITIES F5) behind runtime primitives.
Related: [ARCHITECTURE.md](../ARCHITECTURE.md) §7/§12, [ADR-012](../adr/ADR-012-durable-workflow-execution.md),
[ADR-007](../adr/ADR-007-durable-consumption.md), [streaming-engine.md](streaming-engine.md),
[segmentation-engine.md](segmentation-engine.md), [integration-engine.md](integration-engine.md),
[customer-identity.md](customer-identity.md), [failure-model.md](failure-model.md).

Evidence labels: **[V]** verified in repo, **[H]** historical measurement, **[C]**
calculated, **[M]** modelled, **[A]** assumption, **[U]** unresolved.

## 1. Responsibilities and source of truth

- Durable execution primitives: versioned workflow definitions/revisions, runs with
  state machine, append-only history, deterministic replay, task queue with leases +
  fencing, durable timers, signals, retries/backoff, idempotent activities, transactional
  outbox integration.
- Host the journey runtime: triggers (event, audience/segment, scheduled, on-demand),
  waits, conditions, A/B splits, goals/exit-while-waiting, re-entry, frequency caps,
  quiet hours, send/webhook steps, scheduled fan-out with bounded paged snapshots,
  failure/error branches.
- Own `journeys.*` / target `workflow.*` state; **not** provider side effects (delegated
  to the side-effect ledger, `integration-engine.md`) and not consent storage.

| Data | Owner | Source of truth |
| --- | --- | --- |
| Workflow/journey definitions | workflow API | `workflow.revisions` (immutable) |
| Run state, history, waiters, signals | workflow runtime | `workflow.runs/history/timers/signals` |
| Goals reached | runtime | `workflow.goals` (unique per run+goal_key) |
| Fan-out snapshot | runtime | `workflow.fanout_members` (captured occurrence audience) |
| Send/webhook side effects | integration ledger | `integration.side_effects` |

## 2. Definitions and immutable revisions

- Definitions are validated JSON (existing journey node vocabulary/types [V]). Every
  published change creates a new immutable revision row; published revisions are never
  mutated in place (INV-C5). Runs pin the revision they started with. New runs use the
  active revision pointer. Definition size bounded (existing 256 KB check [V]).
- Versioning: in-flight runs stay on their pinned revision; brownfield changes to an
  in-flight run use recorded history markers (patch/migration commands emitted by code),
  never JSON mutation. Replay asserts command compatibility and fails explicitly on mismatch.

```sql
CREATE SCHEMA IF NOT EXISTS workflow;

CREATE TABLE workflow.revisions (
    workflow_id  uuid NOT NULL,
    revision     integer NOT NULL CHECK (revision >= 1),
    kind         text NOT NULL DEFAULT 'journey',          -- journey | generic
    name         text NOT NULL,
    definition   jsonb NOT NULL CHECK (jsonb_typeof(definition) = 'object' AND pg_column_size(definition) <= 262144),
    definition_sha256 bytea NOT NULL CHECK (octet_length(definition_sha256) = 32),
    status       text NOT NULL DEFAULT 'draft' CHECK (status IN ('draft','active','archived')),
    reentry_policy text NOT NULL DEFAULT 'never'
                 CHECK (reentry_policy IN ('never','after_completion','always')),
    validation_errors jsonb,
    created_by   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, revision)
);
CREATE UNIQUE INDEX workflow_revisions_one_active_uidx
    ON workflow.revisions (workflow_id) WHERE status = 'active';
```

## 3. Runs, history, state machine

```sql
CREATE TABLE workflow.runs (
    run_id          uuid PRIMARY KEY DEFAULT uuidv7(),
    workflow_id     uuid NOT NULL,
    revision        integer NOT NULL,
    customer_id     text NOT NULL,
    entry_epoch     integer NOT NULL DEFAULT 1 CHECK (entry_epoch >= 1),
    business_key    text,              -- optional dedupe/re-entry grouping
    status          text NOT NULL DEFAULT 'running' CHECK (status IN
                    ('running','waiting','completed','exited','cancelled','failed')),
    current_node_id text,
    state           jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(state) = 'object'),
    started_at      timestamptz NOT NULL DEFAULT now(),
    ended_at        timestamptz,
    end_reason      text,
    lease_id        uuid,
    lease_until     timestamptz,
    fencing_token   bigint NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CHECK ((status IN ('completed','exited','cancelled','failed')) = (ended_at IS NOT NULL))
);
CREATE UNIQUE INDEX workflow_runs_one_active_uidx
    ON workflow.runs (workflow_id, customer_id) WHERE status IN ('running','waiting');

CREATE TABLE workflow.history (
    run_id       uuid NOT NULL REFERENCES workflow.runs(run_id) ON DELETE CASCADE,
    seq          bigint NOT NULL CHECK (seq >= 1),
    event_type   text NOT NULL,  -- run_started, node_entered, wait_scheduled, timer_fired,
                                 -- signal_received, activity_scheduled/completed, split_assigned,
                                 -- goal_reached, run_completed, run_failed, replay_mismatch
    payload      jsonb NOT NULL DEFAULT '{}'::jsonb,
    command_id   uuid,
    recorded_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)
);
```

**Run state machine:** `running → waiting → running … → terminal` (`completed | exited |
cancelled | failed`). Terminal states are immutable; re-entry after terminal follows
`reentry_policy`. `running` is leased by one worker; `waiting` parks on a durable timer/event
waiter. Only the replay engine transitions runs, appending history in the same transaction (§9).

```rust
pub enum RunStatus { Running, Waiting, Completed, Exited, Cancelled, Failed }
pub enum RunCommand {
    ScheduleTimer { node_id: String, due_at: DateTime<Utc> },
    AwaitEvent { node_id: String, event_type: String, timeout_at: Option<DateTime<Utc>> },
    ScheduleActivity { node_id: String, kind: ActivityKind, payload: Value, idempotency_key: String },
    RecordNode { node_id: String, label: String },
    Complete { reason: String }, Exit { reason: String }, Fail { reason: String },
}
```

## 4. Deterministic replay rules

- Workflow code is a pure state machine over `(revision definition, ordered history)`.
  Replay produces the same `Vec<RunCommand>` for the same inputs; commands already
  recorded are matched by `(node_id, command kind, command_id)` and skipped, new commands
  are appended.
- Non-deterministic values are **recorded, not re-derived**: time from
  `WorkflowContext::now()` (recorded at decision points), randomness/jitter/split variants
  from recorded events or deterministic seeded derivation from `run_id + node_id`;
  activity keys are functions of `(run_id, node_id, entry_epoch)`; config affecting
  transitions is captured in history on first use.
- Forbidden in transition code: direct clock/random/network/DB writes; side effects only
  through recorded activities/intents. Replay mismatch records `ReplayMismatch` and fails
  the run explicitly (no silent divergence).

## 5. Tasks, leases, fencing, retries

```sql
CREATE TABLE workflow.tasks (
    task_id        uuid PRIMARY KEY DEFAULT uuidv7(),
    run_id         uuid REFERENCES workflow.runs(run_id) ON DELETE CASCADE,
    kind           text NOT NULL,            -- activity | timer | signal | run_advance
    node_id        text,
    payload        jsonb NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key text UNIQUE,
    status         text NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending','claimed','completed','failed','dead')),
    attempts       integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts   integer NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 50),
    due_at         timestamptz NOT NULL DEFAULT now(),
    lease_id       uuid,
    lease_until    timestamptz,
    fencing_token  bigint NOT NULL DEFAULT 0,
    last_error     text,
    result         jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'claimed') = (lease_id IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX workflow_tasks_claim_idx ON workflow.tasks (due_at, task_id)
    WHERE status IN ('pending','failed');
CREATE INDEX workflow_tasks_lease_idx ON workflow.tasks (lease_until) WHERE status = 'claimed';
```

- Claim: `UPDATE ... SET status='claimed', lease_id=$, lease_until=now()+lease,
  fencing_token=fencing_token+1 WHERE task_id IN (SELECT ... WHERE due_at<=now() AND
  status IN ('pending','failed') ORDER BY due_at LIMIT $n FOR UPDATE SKIP LOCKED)
  RETURNING *`. Every completion/failure mutates `WHERE task_id=$ AND lease_id=$ AND
  fencing_token=$`; zero rows means stale worker, result discarded (INV-R2).
- Lease expiry is reclaimable; expired in-flight activities retry only when idempotency
  key/activity semantics allow (§6). Backoff default (existing pattern [V]):
  `min(1h, 4^attempt s) ± 10% jitter`, configurable; permanent errors → `dead` (DLQ, explicit
  operator retry/cancel); retryable errors requeue with `due_at`.
- Run execution itself is leased on `workflow.runs(lease_id, lease_until, fencing_token)`
  and all history/state mutations are fenced by the same token.

## 6. Activities, idempotency, outbox

- Activities are at-least-once invocations of idempotent handlers; idempotency key
  `sha256(run_id || node_id || entry_epoch || activity_kind)` is unique in `workflow.tasks`
  and reused on retry.
- Side-effecting activities **never call providers directly**: they write a durable intent
  into the unified side-effect ledger (`integration-engine.md`) keyed by the deterministic
  idempotency key, completing when the intent is durably recorded. Delivery outcomes
  (accepted/unknown/failed) return as signals/receipts recorded in history; ambiguity never
  triggers duplicate intents.
- Transactional outbox: ingestion/API transactions write signals/outbox rows with
  events/membership; workflow transitions write outbox events (webhook emits, segment
  signals, journey entered/completed webhooks) with history/state. Consumer progress uses
  row-state claims or horizon-safe watermarks, never a bare allocated sequence (ADR-007,
  INV-C2). `LISTEN/NOTIFY` only wakes workers; polling `due_at` is the durable path.

## 7. Timers and signals

```sql
CREATE TABLE workflow.timers (
    run_id      uuid NOT NULL REFERENCES workflow.runs(run_id) ON DELETE CASCADE,
    node_id     text NOT NULL,
    due_at      timestamptz NOT NULL,
    status      text NOT NULL DEFAULT 'scheduled'
                CHECK (status IN ('scheduled','claimed','fired','cancelled','expired')),
    lease_id    uuid, lease_until timestamptz, fencing_token bigint NOT NULL DEFAULT 0,
    fired_reason text, created_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz,
    PRIMARY KEY (run_id, node_id)
);
CREATE INDEX workflow_timers_due_idx ON workflow.timers (due_at) WHERE status = 'scheduled';

CREATE TABLE workflow.signals (
    signal_id   uuid PRIMARY KEY DEFAULT uuidv7(),
    signal_type text NOT NULL CHECK (signal_type IN
                 ('event','segment_enter','segment_exit','api_trigger','scheduled','receipt','goal')),
    dedupe_key  text NOT NULL UNIQUE CHECK (char_length(dedupe_key) BETWEEN 1 AND 255),
    workflow_id uuid,
    customer_id text,
    event_id    uuid,
    occurred_at timestamptz NOT NULL,
    payload     jsonb NOT NULL DEFAULT '{}'::jsonb,
    status      text NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','processing','processed','failed')),
    attempts    integer NOT NULL DEFAULT 0,
    lease_id    uuid, lease_until timestamptz, fencing_token bigint NOT NULL DEFAULT 0,
    processed_at timestamptz, error text,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workflow_signals_claim_idx ON workflow.signals (received_at, signal_id)
    WHERE status IN ('pending','failed');
```

- Dedupe keys (existing patterns [V]): `event:<event_id>`,
  `segment_enter:<segment_id>:<customer_id>:<rule_version>`, `api:<idempotency_key>`,
  `scheduled:<workflow_id>:<occurrence>`, `receipt:<provider>:<provider_event_id>`; duplicates no-op.
- Timer claim/fire is fenced and appends `TimerFired` to history in one transaction; event
  waits park on waiters indexed by `(event_type, customer_id)` with optional timeout in
  `due_at` [V]; firing a timer/waiter twice is idempotent via history matching.
- `api_trigger` validates its idempotency key; scheduled materialisation creates one signal
  per cron occurrence (5-field cron + timezone [V]), no duplicates across restarts.

## 8. Journey semantics (must be preserved; PRODUCT_CAPABILITIES F5)

- **Triggers:** `event` (optional filters matched at decision time and recorded), `segment_enter`
  (live audience only; static lists allowed only with scheduled trigger [V validation]),
  `scheduled` (cron + timezone + optional audience), on-demand API (`api_trigger`). Entry
  conditions are evaluated once per run and the outcome recorded (`entry_checked`) [V].
- **Nodes:** `wait_duration`, `wait_until_event` (labels `matched`/`timeout`), `condition`
  (uses the segmentation rule AST evaluator, branch outcome recorded), `ab_split` (2–4 unique
  variants incl. `control`, weights 1–99 sum 100 [V]; deterministic recorded assignment),
  `send_email|send_sms|send_push|send_in_app` (side-effect intent with idempotency key; one
  logical send per journey/run/node/version [V]), `webhook` (via integration ledger), `goal`
  node and end. Max execution steps per advance bounded (existing 64 [V]).
- **Wait behaviour:** before scheduling a wait or send, apply quiet hours (node overrides
  trigger; timezone `profile` fallback UTC; DST-aware via PostgreSQL timezone database [V])
  moving wake/send time past the quiet window; invalid timezones fall back to UTC [V].
- **Entry eligibility:** active run uniqueness per `(workflow_id, customer_id)` [V];
  `reentry_policy` `never | after_completion | always` evaluated against run history [V];
  trigger `frequency_cap` (`window` 24h or 7d, `max` 1..1000 [V]) evaluated at entry under
  a per-customer/workflow lock and recorded in history. Rejections are not silent —
  recorded as skipped entry reason for observability (no run row).
- **Goals and exit-while-waiting:** goals declared with event + window; matching signals
  record unique `workflow.goals(run_id, goal_key)` (idempotent [V]) and exit/advance the run.
  Waiting runs are swept for exits (segment exit / goal / audience removal) via a durable
  rotating cursor and bounded pages (existing pattern [V]); never load all runs. Exit records
  reason and cancels/expires waiters.
- **Failure/error branches:** node/activity failure retries per policy, then follows an
  explicit validated error edge if present or fails the run with `end_reason`; dead tasks
  surface for operator action; cancellation (API, erasure, merge conflict) cancels waiters.
- **Scheduled fan-out (bounded paged snapshots, no full-list loads):** an occurrence signal
  creates a durable snapshot in bounded keyset pages by customer id (existing page size 50
  [V]): `workflow.fanout_progress(signal_id, total, updated_at)` +
  `workflow.fanout_members(signal_id, ordinal, customer_id, processed, run_id)` with
  `UNIQUE(signal_id, customer_id)` [V]. Membership changes after capture do not alter the
  occurrence audience. Each member passes re-entry/frequency-cap admission and records
  `run_id`; retries skip `processed=true`; the parent completes only when all pages finish.
  Materialisation resumes from progress/members, never a single full-list query.
- Legacy `journeys.*` tables (`journey_defs/revisions/runs/waiters/signals/goals`,
  `schedule_fanout_*`, `waiting_sweep_cursor`) migrate behind the runtime primitives
  (outbox bridge for in-flight work, dual-run parity, drain, then remove) — FEATURE_PARITY
  F5 and legacy removal gates.

## 9. Concurrency, transactions, failure behaviour

- One transaction per state transition: lock run with lease/fencing, replay history, append
  history (unique seq), apply state/status, insert timers/tasks/outbox, commit. A stale
  worker's fenced update matches zero rows and rolls back its history insert — no partial history.
- Side-effect intents are deterministic; retry of the same transition reuses the same
  idempotency key and creates no duplicate intent.
- Per-customer ordering uses admission locks on `(workflow_id, customer_id)` (unique active
  index + advisory xact lock); triggers are at-least-once, deduped by signal key.
- Crash/lease expiry: run/task reclaimable; replay resumes; timer firing is idempotent;
  ambiguous activity results belong to the side-effect ledger (never blind retry).
- Fail loudly: missing revision, replay mismatch or storage error marks run failed with an
  explicit `end_reason` and error metric; never silently complete.

## 10. Observability, resource limits, testing

Metrics: `workflow_tasks_due_lag_seconds{kind}`, `workflow_run_lease_reclaims_total`,
`workflow_timers_due_lag_seconds`, `workflow_stuck_waits` (waiting past due/no waiter index),
`workflow_replay_mismatch_total`, `workflow_signals_pending`,
`workflow_signals_dedupe_hits_total`, `workflow_fanout_progress{signal}`,
`workflow_runs_by_status`, `workflow_goal_reached_total`,
`workflow_activity_outcome_total{outcome}`, `outbox_lag_seconds`. Readiness covers worker
beat and lease reclaim health.

Limits: definition ≤256 KB [V], payloads bounded (history payload/context caps), task
claim batches bounded, per-role pool/concurrency caps, per-run step cap 64 per advance [V],
fan-out page size bounded and snapshot member rows retention bounded.

Tests:

- **Replay determinism:** fixture histories replayed twice produce identical commands;
  recorded time/random/split values respected; mutated revision/definition is rejected;
  replay mismatch surfaces failure.
- **Crash/lease expiry:** kill worker after claim and after external intent commit;
  expired lease reclaimed; stale worker's fenced commit writes zero history; timers fire
  exactly once effectively.
- **Journey scenarios:** event/segment/scheduled/on-demand triggers, waits (duration/event
  matched/timeout), conditions, A/B split determinism, send idempotency, goals and
  exit-while-waiting, failure/error branches.
- **Re-entry and caps:** never/after_completion/always; active-run uniqueness; frequency
  cap 24h/7d; quiet hours incl. DST boundary and profile timezone fallback.
- **Schedule snapshot:** paged fan-out with concurrent membership change, crash mid-fanout,
  retry without duplicate runs; assert no full-list query.
- **Migration parity:** legacy journey corpus produces equivalent runs/waits/goals.

## 11. Dependencies, limitations, acceptance criteria

Depends on: outbox/tasks/leases (`streaming-engine.md`), segmentation evaluator, identity merge
events, integration ledger, resource roles. No sharding/distributed transactions (ADR-015).

Limitations: no external Temporal server (ADR-023); workflow code stays replay-safe by
convention and review; in-flight revision changes require recorded patch markers; fan-out
scope is bounded by snapshot size and retention; quiet-hours adjustments apply to waits/sends,
not event occurrence time.

Acceptance criteria:

1. Immutable workflow revisions with active pointer and validation; runs pin revision;
   replay from history is deterministic and recorded time/randomness/split values.
2. Run/activity state machines use PostgreSQL leases + fencing tokens validated in the
   same statement; stale workers cannot commit state/history (crash/expiry tests pass).
3. Durable timers on `due_at` index, deduped signals, retry/backoff, idempotent activity
   keys and outbox integration implemented; no bare sequence checkpoints.
4. All journey contracts (triggers, waits, conditions, splits, goals/exit-while-waiting,
   re-entry, frequency caps, quiet hours, webhooks/sends via ledger, bounded paged
   scheduled fan-out, failure branches) have passing scenario tests and parity with legacy
   semantics.
5. Fan-out never loads a full audience list; snapshot pages resume after crash without
   duplicate runs.
6. Observability exposes task lag, timer lag, stuck waits, lease reclaims, replay
   mismatches and outbox lag; readiness reflects worker health.

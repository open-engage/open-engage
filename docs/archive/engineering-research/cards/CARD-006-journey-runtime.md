# CARD-006 — Journey runtime (state machine, timers, event waits, A/B, goals)

## Header

| Field | Value |
|---|---|
| ID | CARD-006 |
| Title | Journey runtime (state machine, timers, event waits, A/B, goals) |
| Priority | P0 |
| Target packages | `crates/engine`, `crates/storage`, `apps/worker`, `apps/api` |
| Depends on | CARD-003, CARD-005, CARD-007, CARD-010 |
| Status | READY |

## Outcome

Own PostgreSQL state machine (`journey_defs/revisions/runs/waiters/signals/
goals`): four triggers, wait-duration timers (`due_at`), wait-until-event,
condition, deterministic A/B, send email/SMS (via CARD-007 ledger+gate),
webhook node (via CARD-008, `ActivationPolicyGate`), update-attribute, goal,
end, draft→active versioning, re-entry policy, **exits evaluated while
waiting**. Out of scope: dry-run simulation, journey editor UI (authoring via API).

## Contracts

- `POST /v1/journeys` scope `admin` → 201 draft (`version:1,active_version:null`);
  `PUT` → new draft version, active unchanged; `POST …/validate` scope `read`
  → 200 `{valid,errors[{path,code,message}],warnings}` (14 codes INT-050;
  errors on POST/PUT/activate→422 `invalid_journey`);
  `POST …/activate|pause` scope `admin`; pause keeps in-flight runs running.
- Triggers: `event`, `segment_enter`, `api`, `scheduled{cron,timezone,segment_id}`.
  `POST …/trigger {user_id,…}` scope `admin`, api-trigger journeys only → 202
  run `{status:running,context.trigger_type:api}`; wrong type→409
  `journey_trigger_mismatch`; not active→409 `journey_not_active`.
- Nodes: `wait_duration{duration}`, `wait_until_event{event,timeout}`,
  `condition{rule}`, `ab_split{variants[{key,weight}]}` (2–4+control,
  deterministic bucket `sha256hex(run_id:node_id)` §06 INT-057),
  `send_email/send_sms{template_id}` (ledger claim CARD-007 §0 formulas),
  `webhook{destination_id,payload}` (CARD-008), `update_attribute{key,value}`,
  `goal{goal}`, `end{outcome}`. Edges labeled `next|true|false|<variant>|matched|timeout`.
- `reentry_policy`: `never|after_completion|always`; ≤1 active run per
  (journey,user) partial unique; blocked auto-trigger → `journey_signals
  (failed,reentry_blocked)`; blocked API trigger → 409 `journey_reentry_blocked`.
- Waits: `journey_waiters(wait_type duration|event, status waiting|claimed|
  fired|cancelled|expired|failed)`; timers by `due_at` (claim via CARD-002 SQL);
  event waits matched on ingest signals; exit conditions checked during waits
  → run `exited(end_reason exit_condition|unsubscribed|suppressed)`, waiter
  cancelled, 0 sends. Goals unique per (run,goal_key) in `journey_goals`.
- Runs API scope `read`: list `GET /v1/journeys/{id}/runs`, get
  `GET /v1/journey-runs/{run_id}` (fields INT-062), cancel scope `admin` →
  200 cancelled; terminal→409 `run_not_cancellable`; unknown→404
  `journey_run_not_found`. Signals status `pending|processing|processed|failed`.

## Edge Cases & Failure Modes

- Cancel∥event race ×100: terminal always, ≤1 send, 0 5xx (INT-065).
- Timer wake p95 ≤30s, event-wait/exit p95 ≤5s (PERF-005); duplicate ticks no-op.
- Version promotion: existing runs keep old `journey_version` forever (INT-051).
- Erasure/suppression/unsubscribe exits open runs (CARD-007/010).
- Trigger storms: dedupe via signals `(event_id)` + re-entry unique (CONC-013).

## Security & Privacy Controls

- Create/activate/pause/trigger/cancel `admin`; reads/validate `read` (06 §3.4).
- Send nodes never bypass `SendPolicyGate`; webhook nodes never capped
  (CARD-008 gate split — INT-081).
- Run context/payloads contain ids/refs only, no raw PII; templates rendered
  by CARD-007 at send time.

## Mandatory Real Tests

INT-050, INT-051, INT-052, INT-053, INT-054, INT-055, INT-056, INT-057,
INT-058, INT-059, INT-060, INT-061, INT-062, INT-065, CONC-013, PERF-005
(+ INT-070/078 gate+unsubscribe paths run with CARD-007).

## Definition of Done (DoD)

- [ ] INT-050 all 14 validate codes exact; warnings don't block activation.
- [ ] INT-055 exit-while-waiting: 0 ledger/jobs/provider calls in all 3 causes.
- [ ] INT-057 A/B recomputed formula == stored variant, ±3pp at n=10000.
- [ ] INT-065 cancel race ×100 clean; PERF-005 gates pass.
- [ ] All Mandatory Real Tests pass in CI `integration`+`chaos`, linked.

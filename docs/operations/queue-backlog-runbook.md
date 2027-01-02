# Queue backlog / freshness runbook

Symptoms: `openengage_worker_freshness_seconds` rising, `openengage_outbox_lag_seconds`,
`openengage_jobs_pending{kind=...}` backlog, `openengage_worker_heartbeat_timestamp`
stale, readiness worker failing.
Detection: `/v1/ops/readiness` or `/up`, `/metrics` queue/worker families,
`openengage status`/`doctor` CLI. Workers run the durable queue adapters
(`ops.tasks`/`ops.outbox`) and bridge any remaining legacy queue rows on each
tick; the former `legacy_drain` tooling was removed with the duplicate runtime
cutover flags.
Steps: check worker role process running (`OPENENGAGE_ROLE`), DB reachability
and pool saturation; inspect failed/dead jobs and `ops.tasks` leases; reclaim
expired leases (`reclaim_expired` via runtime tick); unblock poison payloads via
operator disposition; verify heartbeat recovers. Escalate stuck durable tasks
with lease/fencing logs (no manual DB lease edits in production).

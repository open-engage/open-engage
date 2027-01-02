# Segmentation cutover runbook (SEG-006)

The planned evaluator and indexed due-time expiry scheduler are the single
canonical segment evaluation paths. The legacy evaluator, `EvaluatorMode`/
`ExpiryMode` switches, per-segment `planner_mode`/`expiry_mode` columns and API
fields, and the legacy `segments.segment_dirty_users` queue are removed.

- Dirty users are enqueued directly into durable `ops.tasks`
  (`segment.dirty_user`) with per-user epoch fencing.
- Rolling-window expiry uses `segments.segment_window_due` to enqueue targeted
  `absence_sweep` tasks; the rotating sweep cursor table is removed.
- The former `OPENENGAGE_SEGMENTS_CUTOVER` facade, rollout flags and legacy
  differential runtime paths were removed in pre-release cleanup; frozen parity
  goldens remain the characterization contract.

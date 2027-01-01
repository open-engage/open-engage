# Segmentation cutover and rollback runbook (SEG-006)

`SegmentsFacade` selects the evaluator behind existing `/v1/segments` and
dashboard adapters without changing payloads.

- `OPENENGAGE_SEGMENTS_CUTOVER=inherit` (default): existing per-segment
  `planner_mode` and `OPENENGAGE_SEGMENT_PLANNER`/`COLUMNAR` flags apply.
- `legacy`: force legacy SQL evaluator (rollback).
- `planner`: force planned/columnar evaluator (cutover).
- `shadow`: run both, log divergences, increment shadow stats, serve legacy.

Drain legacy dirty queue before cutover: `SegmentsFacade::require_drained_for_cutover`
returns `segment_dirty_backlog_not_drained:<n>` while unleased rows remain in
`segments.segment_dirty_users`. The queue is shared; the drain is one-way per
segment once legacy writers are disabled. Rollback flips the flag back to
`legacy`/`inherit`; legacy tables/routes are retained until LEG-003.

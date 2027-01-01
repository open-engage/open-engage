# Legacy segment evaluator removal status (LEG-003)

- Oracle corpus archived (see `docs/archive/legacy-segment-oracle/README.md`).
- Planner/columnar path is the sole new-path evaluator (`SegmentsFacade` with
  `OPENENGAGE_SEGMENTS_CUTOVER=planner|shadow`; SEG-002 columnar strategy).
- Legacy evaluator symbols remain in `crates/engine/src/segments/evaluation.rs`
  and storage evaluation helpers until the deprecation window completes;
  removal is staged with the legacy queue/table drop (LEG-002/LEG-004) once
  rollback defaults flip. Guard tests and archive docs are checked in.

# Archived legacy segment evaluator oracle (LEG-003)

The BASE-002/SEG-001 differential oracle corpus and reports remain archived
under `benchmarks/results/` and `docs/engineering/evidence/` as historical
evidence. Active planner tests use frozen fixtures with expected outcomes
independent of the legacy evaluator (`crates/domain/tests/rule_plan.rs`,
`crates/engine/tests/segment_planner.rs`, SEG-006 shadow stats).

Legacy evaluator removal status: SEG-006 `SegmentsFacade` supports per-deployment
`legacy|planner|shadow` cutover and shadow comparison; the legacy evaluator code
path remains selectable only for documented rollback (`OPENENGAGE_SEGMENTS_CUTOVER=legacy`
or default inherit) until the deprecation window closes after PROD-003 evidence.
New deployments/cutover use the planner/columnar path exclusively via the facade.
No active tests depend on the legacy evaluator being the production default.

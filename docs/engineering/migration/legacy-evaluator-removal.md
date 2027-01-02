# Legacy segment evaluator removal status (LEG-003)

- Oracle corpus archived (see `docs/archive/legacy-segment-oracle/README.md`).
- The legacy evaluator, `EvaluatorMode`, `ExpiryMode`, per-segment
  `planner_mode`/`expiry_mode` columns and API fields are removed. Planned
  evaluation and the indexed due-time rolling-window scheduler are the single
  evaluation/expiry paths.
- Frozen parity goldens remain in `crates/testkit/fixtures/parity/corpus.json`
  and are replayed against the planned evaluator; pure legacy oracle replay is
  confined to test-only helpers.
- The legacy `segments.segment_dirty_users` queue table and rotating
  `segments.sweep_cursor` are dropped from the baseline schema; dirty work lives
  in `ops.tasks` with per-user epoch fencing.

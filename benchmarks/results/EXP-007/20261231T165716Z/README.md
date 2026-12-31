# EXP-007 — Durable checkpoint commit-order concurrency and fault prototype

- **Run ID / artifact:** `benchmarks/results/EXP-007/20261231T165716Z` (all numbers below are **Measured (this goal)** unless stated)
- **Task:** EXP-007; **Gate:** ADR-007 (INV-C2, INV-R2); feeds DUR-001/DUR-002
- **Seeds / runs:** base seed `20261231`, runs per scenario `5`
- **Disposable PostgreSQL:** container `oe-pg18-exp007`, host `127.0.0.1:55443`, database `postgres`

## Verdict

**PASS: naive sequence and xid cursors demonstrate the commit-order anomaly (committed work skipped); row_state_claims and snapshot_horizon pass all interleaving and fault scenarios with zero skipped committed work.**

- All required checks passed: **True** (585/585 checks passed, 0 required failed)
- Naive commit-order anomaly demonstrated: **True**
- Row-state claim protocol passed: **True**
- Snapshot-horizon watermark protocol passed: **True**

## Protocol headline (Measured (this goal))

| Protocol | Scenarios | Runs | Skipped committed | Duplicate effects | Stale-worker rejections | Failed runs | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| bare_sequence_cursor | 2 | 10 | 10 | 0 | 0 | 0 | anomaly demonstrated (negative control) |
| bare_xid_cursor | 1 | 5 | 5 | 0 | 0 | 0 | anomaly demonstrated (negative control) |
| row_state_claims | 10 | 50 | 0 | 0 | 20 | 0 | pass |
| snapshot_horizon | 10 | 50 | 0 | 0 | 20 | 0 | pass |

## Scenarios

| Scenario | Protocol | Runs | Passed | Skipped committed | Duplicate effects | Stale-worker rejections | Anomaly demonstrated |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| naive_seq_cursor_late_commit | bare_sequence_cursor | 5 | 5 | 5 | 0 | 0 | True |
| naive_seq_cursor_three_tx | bare_sequence_cursor | 5 | 5 | 5 | 0 | 0 | True |
| naive_xid_cursor_late_commit | bare_xid_cursor | 5 | 5 | 5 | 0 | 0 | True |
| proto_a_concurrent_claim_skip_locked | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_a_concurrent_consumers_seeded | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_a_crash_after_claim | row_state_claims | 5 | 5 | 0 | 0 | 5 | — |
| proto_a_crash_after_complete_commit | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_a_crash_before_complete_commit | row_state_claims | 5 | 5 | 0 | 0 | 5 | — |
| proto_a_late_commit_producer | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_a_seeded_interleavings | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_a_stale_worker_and_lease_expiry | row_state_claims | 5 | 5 | 0 | 0 | 10 | — |
| proto_a_three_tx_late_commit | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_a_unaffected_by_long_tx | row_state_claims | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_abort_late_tx | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_concurrent_projection_refresh | snapshot_horizon | 5 | 5 | 0 | 0 | 10 | — |
| proto_b_crash_before_commit_atomic | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_effect_committed_crash_replay_idempotent | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_late_commit_producer | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_long_tx_pins_horizon | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_seeded_interleavings | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |
| proto_b_stale_checkpoint_predicate | snapshot_horizon | 5 | 5 | 0 | 0 | 5 | — |
| proto_b_stale_worker_checkpoint_fencing | snapshot_horizon | 5 | 5 | 0 | 0 | 5 | — |
| proto_b_three_tx_late_commit | snapshot_horizon | 5 | 5 | 0 | 0 | 0 | — |

## Representative measured facts (first run per scenario)

Observed xids, sequences, horizons, checkpoints, claim/process sets and counts from `raw/scenarios.jsonl`; these are correctness observations, not latency or throughput measurements.

- **naive_seq_cursor_late_commit** (`bare_sequence_cursor`, run 1): `{"anomaly_demonstrated": true, "committed": ["e1", "e2"], "last_seq": 2, "processed": ["e2"], "rows_seen_after_late_commit": [], "skipped_committed": 1, "skipped_event_keys": ["e1"], "skipped_labels": ["seq:1"], "visible_before_late_commit": ["e2"]}`
- **naive_xid_cursor_late_commit** (`bare_xid_cursor`, run 1): `{"anomaly_demonstrated": true, "committed": ["e1", "e2"], "cursor_xid": 2409, "processed": ["e2"], "rows_seen_after_late_commit": [], "skipped_committed": 1, "skipped_event_keys": ["e1"], "skipped_labels": ["seq:1"], "visible_before_late_commit": ["e2"]}`
- **naive_seq_cursor_three_tx** (`bare_sequence_cursor`, run 1): `{"anomaly_demonstrated": true, "commit_order": ["e2", "e3", "e1"], "committed": ["e1", "e2", "e3"], "last_seq": 3, "observed_batches": [["e2"], ["e3"], []], "processed": ["e2", "e3"], "skipped_committed": 1, "skipped_event_keys": ["e1"], "skipped_labels": ["seq:1"]}`
- **proto_a_late_commit_producer** (`row_state_claims`, run 1): `{"claim_while_producer_open": null, "committed_tasks": [1, 2], "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "first_claimed": 2, "out_of_id_order": true, "processed_order": [2, 1], "processed_tasks": [1, 2], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0}`
- **proto_a_three_tx_late_commit** (`row_state_claims`, run 1): `{"commit_order": [3, 2, 1], "committed_tasks": [1, 2, 3], "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "insert_order": [1, 2, 3], "processed_order": [3, 2, 1], "processed_tasks": [1, 2, 3], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0}`
- **proto_a_stale_worker_and_lease_expiry** (`row_state_claims`, run 1): `{"committed_tasks": [1], "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "processed_order": [1], "processed_tasks": [1], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 2}`
- **proto_a_crash_before_complete_commit** (`row_state_claims`, run 1): `{"committed_tasks": [1], "crash_rolled_back": true, "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "processed_order": [1], "processed_tasks": [1], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 1}`
- **proto_a_crash_after_claim** (`row_state_claims`, run 1): `{"attempts": 2, "committed_tasks": [1], "crash_after_claim": true, "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "processed_order": [1], "processed_tasks": [1], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 1}`
- **proto_a_crash_after_complete_commit** (`row_state_claims`, run 1): `{"committed_tasks": [1], "crash_after_commit_persisted": true, "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "processed_order": [1], "processed_tasks": [1], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0}`
- **proto_a_concurrent_claim_skip_locked** (`row_state_claims`, run 1): `{"committed_tasks": [1, 2], "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "first_claimed": 2, "locked_task_id": 1, "processed_order": [2, 1], "processed_tasks": [1, 2], "second_claimed": 1, "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0}`
- **proto_a_concurrent_consumers_seeded** (`row_state_claims`, run 1): `{"claims_per_worker": [2, 2, 2, 2], "committed_tasks": [1, 2, 3, 4, 5, 6, 7, 8], "duplicate_claims": 0, "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "processed_tasks": [1, 2, 3, 4, 5, 6, 7, 8], "seeded_tasks": 8, "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0, "worker_count": 4}`
- **proto_a_unaffected_by_long_tx** (`row_state_claims`, run 1): `{"committed_tasks": [1, 2, 3], "duplicate_effects": 0, "failed_or_unfinished_tasks": 0, "long_tx_open_during_processing": true, "long_tx_xid": 2936, "processed_during_long_tx": [1, 2, 3], "processed_order": [1, 2, 3], "processed_tasks": [1, 2, 3], "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0}`
- **proto_a_seeded_interleavings** (`row_state_claims`, run 1): `{"committed_tasks": [1, 2, 3, 4, 5], "concern": "row-state queue claim order follows commit visibility, not id order", "duplicate_effects": 0, "expected_processed_order": [2, 1, 4, 5, 3], "failed_or_unfinished_tasks": 0, "permutation": [1, 0, 3, 4, 2], "processed_order": [2, 1, 4, 5, 3], "processed_tasks": [1, 2, 3, 4, 5], "schedule_seed": 20261231, "skipped_committed": 0, "skipped_task_ids": [], "stale_worker_rejected": 0}`
- **proto_b_late_commit_producer** (`snapshot_horizon`, run 1): `{"committed_events": ["e1", "e2"], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3105, "final_last_seq": 2, "inserted_attempts": 2, "pass1_horizon": 3102, "pass1_selected_seq": [], "pass1_xip": ["3102"], "pass2_horizon": 3105, "pass2_processed_seq": [1, 2], "pass2_selected_seq": [1, 2], "processed_events": ["e1", "e2"], "processed_seq_order": [1, 2], "projection_rows": 2, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`
- **proto_b_abort_late_tx** (`snapshot_horizon`, run 1): `{"aborted_event_visible": false, "committed_events": ["e2"], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3160, "final_last_seq": 2, "inserted_attempts": 1, "pass1_horizon": 3157, "pass1_processed_seq": [], "pass2_horizon": 3160, "pass2_processed_seq": [2], "processed_events": ["e2"], "processed_seq_order": [2], "projection_rows": 1, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`
- **proto_b_three_tx_late_commit** (`snapshot_horizon`, run 1): `{"commit_order": [3, 2, 1], "committed_events": ["e1", "e2", "e3"], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3218, "final_last_seq": 3, "insert_order": [1, 2, 3], "inserted_attempts": 3, "pass_processed_batches": [[], [], [1, 2, 3], []], "processed_events": ["e1", "e2", "e3"], "processed_seq_order": [1, 2, 3], "projection_rows": 3, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`
- **proto_b_long_tx_pins_horizon** (`snapshot_horizon`, run 1): `{"committed_during_stall": 1, "committed_events": ["e1"], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "event_producer_xid": 3283, "final_checkpoint_xid": 3285, "final_last_seq": 1, "inserted_attempts": 1, "long_tx_xid": 3282, "pass_stale_flags": [false, false], "pinned_horizon": 3282, "processed_after_release": 1, "processed_during_stall": 0, "processed_events": ["e1"], "processed_seq_order": [1], "projection_rows": 1, "released_horizon": 3285, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`
- **proto_b_stale_worker_checkpoint_fencing** (`snapshot_horizon`, run 1): `{"committed_events": ["e1", "e2"], "concurrent_workers": 2, "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3339, "final_last_seq": 2, "inserted_attempts": 2, "processed_events": ["e1", "e2"], "processed_seq_order": [1, 2], "projection_rows": 2, "result_processed": [[1, 2], []], "skipped_committed": 0, "skipped_event_keys": [], "stale_reasons": ["pg_error_40001"], "stale_worker_rejected": 1, "winners": ["w1"]}`
- **proto_b_stale_checkpoint_predicate** (`snapshot_horizon`, run 1): `{"checkpoint_after": 3390, "checkpoint_before": 3390, "committed_events": ["e1"], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3390, "final_last_seq": 1, "inserted_attempts": 1, "processed_events": ["e1"], "processed_seq_order": [1], "projection_rows": 1, "skipped_committed": 0, "skipped_event_keys": [], "stale_cas_rows": 0, "stale_worker_rejected": 1}`
- **proto_b_crash_before_commit_atomic** (`snapshot_horizon`, run 1): `{"committed_events": ["e1"], "crash_rolled_back_all": true, "crash_staged_seq": [1], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3436, "final_last_seq": 1, "inserted_attempts": 1, "processed_events": ["e1"], "processed_seq_order": [1], "projection_rows": 1, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`
- **proto_b_effect_committed_crash_replay_idempotent** (`snapshot_horizon`, run 1): `{"committed_events": ["e1"], "duplicate_effects": 0, "duplicate_processing_attempts": 1, "final_checkpoint_xid": 3487, "final_last_seq": 1, "inserted_attempts": 1, "pre_crash_checkpoint": 0, "processed_events": ["e1"], "processed_seq_order": [1], "projection_rows": 1, "replay_inserted_count": 0, "replay_processed_seq": [1], "replay_replayed_count": 1, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`
- **proto_b_concurrent_projection_refresh** (`snapshot_horizon`, run 1): `{"committed_events": ["e1", "e2", "e3"], "concurrent_workers": 3, "duplicate_effects": 0, "duplicate_processing_attempts": 0, "final_checkpoint_xid": 3542, "final_last_seq": 3, "inserted_attempts": 3, "processed_events": ["e1", "e2", "e3"], "processed_seq_order": [1, 2, 3], "projection_rows": 3, "skipped_committed": 0, "skipped_event_keys": [], "stale_reasons": ["pg_error_40001", "pg_error_40001"], "stale_worker_rejected": 2, "winner_count": 1}`
- **proto_b_seeded_interleavings** (`snapshot_horizon`, run 1): `{"committed_events": ["e1", "e2", "e3", "e4", "e5"], "duplicate_effects": 0, "duplicate_processing_attempts": 0, "expected_processed_order": [1, 2, 3, 4, 5], "final_checkpoint_xid": 3608, "final_last_seq": 5, "inserted_attempts": 5, "pass_processed_batches": [[], [1, 2], [], [], [3, 4, 5], []], "permutation": [1, 0, 3, 4, 2], "processed_events": ["e1", "e2", "e3", "e4", "e5"], "processed_seq_order": [1, 2, 3, 4, 5], "projection_rows": 5, "schedule_seed": 20261231, "skipped_committed": 0, "skipped_event_keys": [], "stale_worker_rejected": 0}`

## Checks

Total `585`, required `585`, passed `585`, required failed `0`. Per-check records are in `raw/checks.jsonl`.

## Decision recommendation

- **Queues / outbox / tasks (Protocol A):** row-state claims with `FOR UPDATE SKIP LOCKED`, lease expiry reclaim, and a fencing token validated in the same statement/transaction as the local effect. No global cursor. Trade-off: cross-producer order is not promised, and clients must handle retries/idempotent external effects.
- **Ordered streams (Protocol B):** snapshot-horizon watermark using a `REPEATABLE READ` snapshot and `pg_snapshot_xmin(pg_current_snapshot())`; process only rows whose producer transaction is below the horizon, commit effects idempotently and advance the checkpoint with a compare-and-swap predicate. Trade-off: a long-running transaction delays progress (it never skips); checkpoint updates need conflict handling/retry and xid wraparound/failover monitoring.
- **Rejected:** bare sequence or xid cursor (negative controls below skip committed work when a lower-sequence/xid transaction commits late).

## Reproduce

```bash
cd "$(git rev-parse --show-toplevel)"
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp007 OPENENGAGE_PG18_PORT=55443 bash bench/postgres18/disposable.sh up
EXP007_PG_CONTAINER=oe-pg18-exp007 EXP007_PG_PORT=55443 python3 -m unittest discover -s experiments/EXP-007/tests -v
cd "$(git rev-parse --show-toplevel)" && python3 experiments/EXP-007/run.py --out-dir benchmarks/results/EXP-007/20261231T165716Z --runs 5 --seed 20261231 --pg-container oe-pg18-exp007 --pg-port 55443
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp007 OPENENGAGE_PG18_PORT=55443 bash bench/postgres18/disposable.sh down
```

## Raw artifacts

- `config.json` — CLI args, seeds, scenario definitions, harness source SHA-256.
- `environment.txt` — commit, host, Docker containers, PostgreSQL version/settings, disk.
- `raw/scenarios.jsonl` — one record per scenario run with raw facts and checks.
- `raw/checks.jsonl` — flattened check records (required/passed/detail).
- `raw/commands.log`, `raw/progress.log` — commands and timing of the run.
- `summary.json`, `summary.md`, `README.md` — derived summary and report.

## Limitations

- Deterministic single-host prototype on disposable PostgreSQL 18; correctness interleavings, not a throughput/latency benchmark. No p50/p95 or capacity claim is made.
- Crashes are simulated by abrupt TCP socket close (rollback) and lease expiry; PG server restart, primary failover, network partitions and process kill during commit were not tested.
- Fresh single-node cluster, so xid wraparound/freeze epoch behavior is not stress-tested. The prototype stores `txid_current()` (epoch-extended bigint) as `producer_xid`; a production implementation must monitor horizon/oldest-xmin and xid wrap.
- Ordered-protocol progress is intentionally gated by the oldest active transaction horizon; long-running transactions stall ordered consumers until they finish.
- External side effects are not exercised; idempotency is modeled with local primary-key projections/upserts and the side-effect ledger remains ADR-013 scope.
- Co-tenant containers/builds may have been running on the same host during the run; timings are informational only and could be affected.
- No PII or production secrets are used; disposable test credentials only.

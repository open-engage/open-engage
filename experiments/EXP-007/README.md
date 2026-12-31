# EXP-007 — Durable checkpoint commit-order concurrency and fault prototype

Python stdlib harness (no production Rust/workspace changes) that uses real PostgreSQL 18
connections to prove the commit-order checkpoint anomaly and evaluate the two protocols in
`docs/engineering/specifications/streaming-engine.md` §3:

- **Protocol A (`row_state_claims`)** — `exp007.tasks` rows claimed with `FOR UPDATE SKIP
  LOCKED`, lease expiry reclaim, and a fencing token validated in the same statement as the
  local effect. No global cursor is assumed; cross-producer ordering is not promised.
- **Protocol B (`snapshot_horizon`)** — ordered stream consumed in a `REPEATABLE READ`
  snapshot; the pass captures `pg_snapshot_xmin(pg_current_snapshot())` as the horizon,
  processes only events whose `producer_xid` is in `[checkpoint_xid, horizon)`, applies
  idempotent projections (`ON CONFLICT DO NOTHING` with attempt records), and advances the
  checkpoint with a compare-and-swap predicate in the same transaction.
- **Negative controls (`bare_sequence_cursor`, `bare_xid_cursor`)** — deliberately unsafe
  cursors that skip committed work when a lower-sequence/lower-xid transaction commits late.

The harness includes a minimal PostgreSQL v3 wire-protocol client (`exp007/pgwire.py`,
supports trust and SCRAM-SHA-256 auth and simple-query protocol) so Python can interleave
real backend transactions deterministically and drop sockets to simulate worker crashes.

## Layout

- `exp007/pgwire.py` — stdlib PG v3 wire client (`PgConnection`, `sql_literal`, SCRAM proof).
- `exp007/naive.py` — bare sequence/xid cursor negative controls.
- `exp007/protocol_a.py` — row-state claim protocol scenarios and invariants.
- `exp007/protocol_b.py` — snapshot-horizon watermark protocol scenarios and invariants.
- `exp007/base.py` — per-scenario schema reset, check/fact collection, shared helpers.
- `exp007/scenarios.py` — deterministic commit permutation and skip detection helpers.
- `exp007/report.py` — deterministic summary aggregation and Markdown rendering.
- `exp007/harness.py` — scenario registry and `run_experiment(...)` driver.
- `tests/test_exp007.py` — pure-logic tests (run without PostgreSQL) plus a PG-gated
  integration test that skips cleanly when `EXP007_PG_CONTAINER` is unset.
- `run.py` — CLI that verifies the disposable container label, runs the matrix, and writes
  artifacts with `SHA256SUMS`.

## Scenarios

- Negative controls: `naive_seq_cursor_late_commit`, `naive_xid_cursor_late_commit`,
  `naive_seq_cursor_three_tx`.
- Protocol A: late-commit producer, three-tx late commit, stale worker + lease expiry,
  crash before completion commit, crash after claim, crash after complete commit,
  concurrent claim with `SKIP LOCKED`, seeded concurrent consumers, unaffected by a long
  transaction, seeded commit-permutation interleavings.
- Protocol B: late-commit producer, aborted late transaction, three-tx late commit,
  long-running transaction pinning the horizon, stale worker checkpoint fencing
  (concurrent RR conflict/0-row CAS), stale checkpoint predicate, crash before commit
  atomicity, committed effect + crash replay idempotency, concurrent projection refresh,
  seeded commit-permutation interleavings.

Every scenario asserts measured facts: `skipped_committed == 0`, no duplicate effects,
processing/attempt logs, and stale-worker rejection counts for both protocols; negatives
must demonstrate the anomaly (`anomaly_demonstrated == True`).

## Run

```bash
cd "$(git rev-parse --show-toplevel)"
OPENENGAGE_PG18_CONTAINER=oe-pg18-exp007 OPENENGAGE_PG18_PORT=55443 \
  bash bench/postgres18/disposable.sh up

# pure tests skip the PG test cleanly
python3 -m unittest discover -s experiments/EXP-007/tests -v

# PG-gated integration test against the disposable container
EXP007_PG_CONTAINER=oe-pg18-exp007 EXP007_PG_PORT=55443 \
  python3 -W error::ResourceWarning -m unittest discover -s experiments/EXP-007/tests -v

# full matrix (default 5 runs, seed 20261231) and artifacts
python3 experiments/EXP-007/run.py \
  --out-dir benchmarks/results/EXP-007/<run-id> --runs 5

OPENENGAGE_PG18_CONTAINER=oe-pg18-exp007 OPENENGAGE_PG18_PORT=55443 \
  bash bench/postgres18/disposable.sh down
```

`run.py` refuses to run unless the container's `open-engage.benchmark` label is
`disposable-pg18`. Published artifacts live under `benchmarks/results/EXP-007/<run-id>/`
(`config.json`, `environment.txt`, `raw/scenarios.jsonl`, `raw/checks.jsonl`,
`raw/commands.log`, `raw/progress.log`, `raw/unit-tests.log`, `summary.json`, `summary.md`,
`README.md`, `SHA256SUMS`).

## Explicit non-goals and limitations

- Correctness/interleaving prototype, not a latency or throughput benchmark; no p50/p95 or
  capacity claims. Co-tenant containers may share the host.
- Crashes are simulated by abrupt TCP socket close and lease expiry; server restart,
  primary failover, network partitions, and production xid wraparound are untested.
- Ordered protocol progress is intentionally gated by the oldest active transaction
  horizon; long-running transactions stall progress but never skip committed work.
- External side effects are modelled with local idempotent projections; the side-effect
  ledger is ADR-013 scope. No production data, secrets, or Rust changes are involved.

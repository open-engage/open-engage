"""EXP-007 experiment driver: run all deterministic PostgreSQL interleaving/fault scenarios."""

from __future__ import annotations

import time
from typing import Callable, Optional

from . import naive, protocol_a, protocol_b
from .base import DEFAULT_CONN, ScenarioContext, run_scenario

SCENARIOS = [
    ("naive_seq_cursor_late_commit", "bare_sequence_cursor", naive.naive_seq_cursor_late_commit),
    ("naive_xid_cursor_late_commit", "bare_xid_cursor", naive.naive_xid_cursor_late_commit),
    ("naive_seq_cursor_three_tx", "bare_sequence_cursor", naive.naive_seq_cursor_three_tx),
    ("proto_a_late_commit_producer", "row_state_claims", protocol_a.proto_a_late_commit_producer),
    ("proto_a_three_tx_late_commit", "row_state_claims", protocol_a.proto_a_three_tx_late_commit),
    ("proto_a_stale_worker_and_lease_expiry", "row_state_claims", protocol_a.proto_a_stale_worker_and_lease_expiry),
    ("proto_a_crash_before_complete_commit", "row_state_claims", protocol_a.proto_a_crash_before_complete_commit),
    ("proto_a_crash_after_claim", "row_state_claims", protocol_a.proto_a_crash_after_claim),
    ("proto_a_crash_after_complete_commit", "row_state_claims", protocol_a.proto_a_crash_after_complete_commit),
    ("proto_a_concurrent_claim_skip_locked", "row_state_claims", protocol_a.proto_a_concurrent_claim_skip_locked),
    ("proto_a_concurrent_consumers_seeded", "row_state_claims", protocol_a.proto_a_concurrent_consumers_seeded),
    ("proto_a_unaffected_by_long_tx", "row_state_claims", protocol_a.proto_a_unaffected_by_long_tx),
    ("proto_a_seeded_interleavings", "row_state_claims", protocol_a.proto_a_seeded_interleavings),
    ("proto_b_late_commit_producer", "snapshot_horizon", protocol_b.proto_b_late_commit_producer),
    ("proto_b_abort_late_tx", "snapshot_horizon", protocol_b.proto_b_abort_late_tx),
    ("proto_b_three_tx_late_commit", "snapshot_horizon", protocol_b.proto_b_three_tx_late_commit),
    ("proto_b_long_tx_pins_horizon", "snapshot_horizon", protocol_b.proto_b_long_tx_pins_horizon),
    ("proto_b_stale_worker_checkpoint_fencing", "snapshot_horizon", protocol_b.proto_b_stale_worker_checkpoint_fencing),
    ("proto_b_stale_checkpoint_predicate", "snapshot_horizon", protocol_b.proto_b_stale_checkpoint_predicate),
    ("proto_b_crash_before_commit_atomic", "snapshot_horizon", protocol_b.proto_b_crash_before_commit_atomic),
    ("proto_b_effect_committed_crash_replay_idempotent", "snapshot_horizon", protocol_b.proto_b_effect_committed_crash_replay_idempotent),
    ("proto_b_concurrent_projection_refresh", "snapshot_horizon", protocol_b.proto_b_concurrent_projection_refresh),
    ("proto_b_seeded_interleavings", "snapshot_horizon", protocol_b.proto_b_seeded_interleavings),
]


def scenario_definitions() -> list[dict]:
    return [
        {"scenario": name, "protocol": protocol}
        for name, protocol, _fn in SCENARIOS
    ]


def run_experiment(
    host: str = DEFAULT_CONN["host"],
    port: int = DEFAULT_CONN["port"],
    user: str = DEFAULT_CONN["user"],
    password: str = DEFAULT_CONN["password"],
    database: str = DEFAULT_CONN["database"],
    seed: int = 20261231,
    runs: int = 1,
    progress_callback: Optional[Callable[[str, dict], None]] = None,
) -> dict:
    conn_kwargs = {
        "host": host,
        "port": int(port),
        "user": user,
        "password": password,
        "database": database,
    }
    records: list[dict] = []
    checks: list[dict] = []
    for scenario_name, protocol, fn in SCENARIOS:
        for run in range(1, int(runs) + 1):
            effective_seed = int(seed) + run - 1
            ctx = ScenarioContext(conn_kwargs, run, effective_seed)
            info = {
                "scenario": scenario_name,
                "protocol": protocol,
                "run": run,
                "seed": effective_seed,
            }
            if progress_callback is not None:
                progress_callback("start", info)
            started = time.monotonic()
            record, scenario_checks = run_scenario(ctx, scenario_name, protocol, fn)
            elapsed = time.monotonic() - started
            if progress_callback is not None:
                progress_callback(
                    "done",
                    {
                        **info,
                        "passed": record["passed"],
                        "elapsed_s": round(elapsed, 3),
                        "checks": len(scenario_checks),
                    },
                )
            records.append(record)
            checks.extend(scenario_checks)
    return {"scenarios": records, "checks": checks}

"""Deterministic aggregation and report rendering for EXP-007 raw records."""

from __future__ import annotations

import json
from collections import defaultdict


def _int_fact(record: dict, key: str) -> int:
    value = record.get("facts", {}).get(key, 0)
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _protocol_passed(protocol: str, recs: list[dict], proto_checks: list[dict]) -> bool:
    if not recs:
        return False
    if any(not r.get("passed", False) for r in recs):
        return False
    if any(c.get("required", True) and not c.get("passed", False) for c in proto_checks):
        return False
    if protocol.startswith("bare_"):
        return all(bool(r.get("facts", {}).get("anomaly_demonstrated")) for r in recs)
    if any(_int_fact(r, "skipped_committed") != 0 for r in recs):
        return False
    return True


def build_summary(
    scenario_records: list[dict], checks: list[dict], config: dict
) -> dict:
    by_protocol: dict[str, dict] = {}
    by_scenario: dict[str, dict] = {}
    protocols = sorted({r["protocol"] for r in scenario_records})
    for protocol in protocols:
        recs = [r for r in scenario_records if r["protocol"] == protocol]
        proto_checks = [c for c in checks if c.get("protocol") == protocol]
        required_failed = sum(
            1
            for c in proto_checks
            if c.get("required", True) and not c.get("passed", False)
        )
        anomaly = (
            all(bool(r.get("facts", {}).get("anomaly_demonstrated")) for r in recs)
            if protocol.startswith("bare_")
            else None
        )
        by_protocol[protocol] = {
            "scenarios": sorted({r["scenario"] for r in recs}),
            "scenario_count": len({r["scenario"] for r in recs}),
            "runs": len(recs),
            "failed_runs": sum(1 for r in recs if not r.get("passed", False)),
            "skipped_committed_total": sum(_int_fact(r, "skipped_committed") for r in recs),
            "duplicate_effects_total": sum(_int_fact(r, "duplicate_effects") for r in recs),
            "stale_worker_rejected_total": sum(
                _int_fact(r, "stale_worker_rejected") for r in recs
            ),
            "anomaly_demonstrated": anomaly,
            "checks_total": len(proto_checks),
            "required_failed": required_failed,
            "passed": _protocol_passed(protocol, recs, proto_checks),
        }

    scenario_names = sorted({r["scenario"] for r in scenario_records})
    for scenario in scenario_names:
        recs = [r for r in scenario_records if r["scenario"] == scenario]
        facts_list = [r.get("facts", {}) for r in recs]
        anomaly_values = [
            bool(f.get("anomaly_demonstrated")) for f in facts_list if "anomaly_demonstrated" in f
        ]
        by_scenario[scenario] = {
            "protocol": recs[0]["protocol"],
            "runs": len(recs),
            "passed_runs": sum(1 for r in recs if r.get("passed", False)),
            "skipped_committed_total": sum(_int_fact(r, "skipped_committed") for r in recs),
            "duplicate_effects_total": sum(_int_fact(r, "duplicate_effects") for r in recs),
            "stale_worker_rejected_total": sum(
                _int_fact(r, "stale_worker_rejected") for r in recs
            ),
            "anomaly_demonstrated": all(anomaly_values) if anomaly_values else None,
            "seeds": sorted({r.get("seed") for r in recs}),
        }

    required_checks = [c for c in checks if c.get("required", True)]
    required_failed_total = sum(1 for c in required_checks if not c.get("passed", False))
    passed_checks = sum(1 for c in checks if c.get("passed", False))
    all_required_checks_passed = len(required_checks) > 0 and required_failed_total == 0
    bare_protocols = [p for p in protocols if p.startswith("bare_")]
    naive_anomaly = bool(bare_protocols) and all(
        by_protocol[p]["anomaly_demonstrated"] for p in bare_protocols
    )
    row_state_pass = by_protocol.get("row_state_claims", {}).get("passed", False)
    snapshot_pass = by_protocol.get("snapshot_horizon", {}).get("passed", False)
    all_pass = (
        all_required_checks_passed
        and naive_anomaly
        and row_state_pass
        and snapshot_pass
    )
    if all_pass:
        verdict = (
            "PASS: naive sequence and xid cursors demonstrate the commit-order anomaly "
            "(committed work skipped); row_state_claims and snapshot_horizon pass all "
            "interleaving and fault scenarios with zero skipped committed work."
        )
    else:
        reasons = []
        if not all_required_checks_passed:
            reasons.append(f"{required_failed_total} required check(s) failed")
        if not naive_anomaly:
            reasons.append("naive cursor anomaly was not demonstrated")
        if not row_state_pass:
            reasons.append("row_state_claims did not pass")
        if not snapshot_pass:
            reasons.append("snapshot_horizon did not pass")
        verdict = "FAIL: " + "; ".join(reasons)

    samples = []
    seen = set()
    for record in scenario_records:
        if record["scenario"] in seen:
            continue
        seen.add(record["scenario"])
        samples.append(
            {
                "scenario": record["scenario"],
                "protocol": record["protocol"],
                "run": record.get("run"),
                "seed": record.get("seed"),
                "facts": record.get("facts", {}),
            }
        )

    return {
        "experiment": config.get("experiment", "EXP-007"),
        "run_id": config.get("run_id"),
        "artifact_path": config.get("artifact_path"),
        "evidence_label": "Measured (this goal)",
        "seed": config.get("seed"),
        "runs_per_scenario": config.get("runs"),
        "pg": config.get("pg"),
        "by_protocol": by_protocol,
        "by_scenario": by_scenario,
        "scenario_samples": samples,
        "checks": {
            "total": len(checks),
            "required_total": len(required_checks),
            "passed_count": passed_checks,
            "failed_count": len(checks) - passed_checks,
            "required_failed": required_failed_total,
        },
        "acceptance": {
            "all_required_checks_passed": all_required_checks_passed,
            "naive_anomaly_demonstrated": naive_anomaly,
            "row_state_claims_pass": row_state_pass,
            "snapshot_horizon_pass": snapshot_pass,
            "verdict": verdict,
        },
        "recommendation": {
            "queues_outbox_tasks": "row_state_claims",
            "ordered_streams": "snapshot_horizon",
            "note": (
                "Hybrid per ADR-007: no global queue cursor; ordered consumers use "
                "snapshot-horizon watermark plus idempotent effects."
            ),
        },
    }


def render_markdown(summary: dict, config: dict) -> str:
    lines: list[str] = []
    lines.append("# EXP-007 — Durable checkpoint commit-order concurrency and fault prototype")
    lines.append("")
    lines.append(
        f"- **Run ID / artifact:** `{summary.get('artifact_path')}` "
        f"(all numbers below are **{summary.get('evidence_label')}** unless stated)"
    )
    lines.append(
        "- **Task:** EXP-007; **Gate:** ADR-007 (INV-C2, INV-R2); feeds DUR-001/DUR-002"
    )
    lines.append(
        f"- **Seeds / runs:** base seed `{summary.get('seed')}`, "
        f"runs per scenario `{summary.get('runs_per_scenario')}`"
    )
    pg = summary.get("pg") or {}
    lines.append(
        f"- **Disposable PostgreSQL:** container `{pg.get('container')}`, "
        f"host `{pg.get('host', '127.0.0.1')}:{pg.get('port')}`, database `{pg.get('database', 'postgres')}`"
    )
    lines.append("")
    lines.append("## Verdict")
    lines.append("")
    lines.append(f"**{summary['acceptance']['verdict']}**")
    lines.append("")
    acceptance = summary["acceptance"]
    lines.append(
        f"- All required checks passed: **{acceptance['all_required_checks_passed']}** "
        f"({summary['checks']['passed_count']}/{summary['checks']['total']} checks passed, "
        f"{summary['checks']['required_failed']} required failed)"
    )
    lines.append(
        f"- Naive commit-order anomaly demonstrated: **{acceptance['naive_anomaly_demonstrated']}**"
    )
    lines.append(
        f"- Row-state claim protocol passed: **{acceptance['row_state_claims_pass']}**"
    )
    lines.append(
        f"- Snapshot-horizon watermark protocol passed: **{acceptance['snapshot_horizon_pass']}**"
    )
    lines.append("")

    lines.append("## Protocol headline (Measured (this goal))")
    lines.append("")
    lines.append(
        "| Protocol | Scenarios | Runs | Skipped committed | Duplicate effects | "
        "Stale-worker rejections | Failed runs | Status |"
    )
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |")
    for protocol in sorted(summary["by_protocol"]):
        entry = summary["by_protocol"][protocol]
        if protocol.startswith("bare_"):
            status = (
                "anomaly demonstrated (negative control)"
                if entry["anomaly_demonstrated"]
                else "ANOMALY NOT DEMONSTRATED"
            )
        else:
            status = "pass" if entry["passed"] else "FAIL"
        lines.append(
            f"| {protocol} | {entry['scenario_count']} | {entry['runs']} | "
            f"{entry['skipped_committed_total']} | {entry['duplicate_effects_total']} | "
            f"{entry['stale_worker_rejected_total']} | {entry['failed_runs']} | {status} |"
        )
    lines.append("")

    lines.append("## Scenarios")
    lines.append("")
    lines.append(
        "| Scenario | Protocol | Runs | Passed | Skipped committed | Duplicate effects | "
        "Stale-worker rejections | Anomaly demonstrated |"
    )
    lines.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
    for scenario in sorted(summary["by_scenario"]):
        entry = summary["by_scenario"][scenario]
        anomaly = (
            "—"
            if entry["anomaly_demonstrated"] is None
            else str(entry["anomaly_demonstrated"])
        )
        lines.append(
            f"| {scenario} | {entry['protocol']} | {entry['runs']} | "
            f"{entry['passed_runs']} | {entry['skipped_committed_total']} | "
            f"{entry['duplicate_effects_total']} | {entry['stale_worker_rejected_total']} | "
            f"{anomaly} |"
        )
    lines.append("")

    lines.append("## Representative measured facts (first run per scenario)")
    lines.append("")
    lines.append(
        "Observed xids, sequences, horizons, checkpoints, claim/process sets and counts "
        "from `raw/scenarios.jsonl`; these are correctness observations, not latency or "
        "throughput measurements."
    )
    lines.append("")
    for sample in summary.get("scenario_samples", []):
        facts = json.dumps(sample["facts"], sort_keys=True, ensure_ascii=False)
        lines.append(f"- **{sample['scenario']}** (`{sample['protocol']}`, run {sample.get('run')}): `{facts}`")
    lines.append("")

    lines.append("## Checks")
    lines.append("")
    lines.append(
        f"Total `{summary['checks']['total']}`, required `{summary['checks']['required_total']}`, "
        f"passed `{summary['checks']['passed_count']}`, required failed "
        f"`{summary['checks']['required_failed']}`. Per-check records are in `raw/checks.jsonl`."
    )
    lines.append("")

    lines.append("## Decision recommendation")
    lines.append("")
    lines.append(
        "- **Queues / outbox / tasks (Protocol A):** row-state claims with `FOR UPDATE SKIP "
        "LOCKED`, lease expiry reclaim, and a fencing token validated in the same statement/"
        "transaction as the local effect. No global cursor. Trade-off: cross-producer order "
        "is not promised, and clients must handle retries/idempotent external effects."
    )
    lines.append(
        "- **Ordered streams (Protocol B):** snapshot-horizon watermark using a `REPEATABLE "
        "READ` snapshot and `pg_snapshot_xmin(pg_current_snapshot())`; process only rows whose "
        "producer transaction is below the horizon, commit effects idempotently and advance "
        "the checkpoint with a compare-and-swap predicate. Trade-off: a long-running "
        "transaction delays progress (it never skips); checkpoint updates need conflict "
        "handling/retry and xid wraparound/failover monitoring."
    )
    lines.append(
        "- **Rejected:** bare sequence or xid cursor (negative controls below skip committed "
        "work when a lower-sequence/xid transaction commits late)."
    )
    lines.append("")

    lines.append("## Reproduce")
    lines.append("")
    lines.append("```bash")
    lines.append('cd "$(git rev-parse --show-toplevel)"')
    container = pg.get("container", "oe-pg18-exp007")
    port = pg.get("port", 55443)
    lines.append(
        f"OPENENGAGE_PG18_CONTAINER={container} OPENENGAGE_PG18_PORT={port} "
        "bash bench/postgres18/disposable.sh up"
    )
    lines.append(
        f"EXP007_PG_CONTAINER={container} EXP007_PG_PORT={port} "
        "python3 -m unittest discover -s experiments/EXP-007/tests -v"
    )
    lines.append(
        config.get(
            "reproduce_command",
            "python3 experiments/EXP-007/run.py --out-dir benchmarks/results/EXP-007/"
            f"{summary.get('run_id')} --runs {summary.get('runs_per_scenario')}",
        )
    )
    lines.append(
        f"OPENENGAGE_PG18_CONTAINER={container} OPENENGAGE_PG18_PORT={port} "
        "bash bench/postgres18/disposable.sh down"
    )
    lines.append("```")
    lines.append("")

    lines.append("## Raw artifacts")
    lines.append("")
    lines.append(
        "- `config.json` — CLI args, seeds, scenario definitions, harness source SHA-256."
    )
    lines.append(
        "- `environment.txt` — commit, host, Docker containers, PostgreSQL version/settings, disk."
    )
    lines.append(
        "- `raw/scenarios.jsonl` — one record per scenario run with raw facts and checks."
    )
    lines.append("- `raw/checks.jsonl` — flattened check records (required/passed/detail).")
    lines.append("- `raw/commands.log`, `raw/progress.log` — commands and timing of the run.")
    lines.append("- `summary.json`, `summary.md`, `README.md` — derived summary and report.")
    lines.append("")

    lines.append("## Limitations")
    lines.append("")
    lines.append(
        "- Deterministic single-host prototype on disposable PostgreSQL 18; correctness "
        "interleavings, not a throughput/latency benchmark. No p50/p95 or capacity claim is made."
    )
    lines.append(
        "- Crashes are simulated by abrupt TCP socket close (rollback) and lease expiry; PG "
        "server restart, primary failover, network partitions and process kill during commit "
        "were not tested."
    )
    lines.append(
        "- Fresh single-node cluster, so xid wraparound/freeze epoch behavior is not stress-tested. "
        "The prototype stores `txid_current()` (epoch-extended bigint) as `producer_xid`; a "
        "production implementation must monitor horizon/oldest-xmin and xid wrap."
    )
    lines.append(
        "- Ordered-protocol progress is intentionally gated by the oldest active transaction "
        "horizon; long-running transactions stall ordered consumers until they finish."
    )
    lines.append(
        "- External side effects are not exercised; idempotency is modeled with local primary-key "
        "projections/upserts and the side-effect ledger remains ADR-013 scope."
    )
    lines.append(
        "- Co-tenant containers/builds may have been running on the same host during the run; "
        "timings are informational only and could be affected."
    )
    lines.append("- No PII or production secrets are used; disposable test credentials only.")
    lines.append("")
    return "\n".join(lines)

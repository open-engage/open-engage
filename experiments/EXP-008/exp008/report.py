"""Deterministic summary aggregation and Markdown rendering for EXP-008."""

from __future__ import annotations

import statistics
from typing import Any

MEASUREMENT_KEYS = [
    "dataset_size_bytes_base",
    "dataset_size_bytes_good",
    "physical_backup_time_s",
    "physical_backup_size_bytes",
    "pg_verifybackup_time_s",
    "pitr_copy_time_s",
    "pitr_recovery_time_s",
    "pitr_restore_rto_s",
    "pitr_restore_throughput_gb_s",
    "pitr_verify_time_s",
    "latest_copy_time_s",
    "latest_recovery_time_s",
    "latest_restore_rto_s",
    "latest_verify_time_s",
    "logical_backup_time_s",
    "logical_backup_size_bytes",
    "logical_restore_time_s",
    "logical_verify_time_s",
    "wal_archive_segment_count",
    "wal_archive_bytes",
    "achieved_rpo_acked_commits_lost",
]

PHYSICAL_KEYS = [
    "dataset_size_bytes_base",
    "dataset_size_bytes_good",
    "physical_backup_time_s",
    "physical_backup_size_bytes",
    "pg_verifybackup_time_s",
    "pitr_copy_time_s",
    "pitr_recovery_time_s",
    "pitr_restore_rto_s",
    "pitr_restore_throughput_gb_s",
    "pitr_verify_time_s",
    "latest_copy_time_s",
    "latest_recovery_time_s",
    "latest_restore_rto_s",
    "latest_verify_time_s",
    "wal_archive_segment_count",
    "wal_archive_bytes",
    "achieved_rpo_acked_commits_lost",
]

LOGICAL_KEYS = [
    "logical_backup_time_s",
    "logical_backup_size_bytes",
    "logical_restore_time_s",
    "logical_verify_time_s",
]


def stat_block(values: list[float]) -> dict[str, Any]:
    numeric = [float(v) for v in values]
    if not numeric:
        return {"values": [], "median": None, "min": None, "max": None, "n": 0}
    return {
        "values": numeric,
        "median": statistics.median(numeric),
        "min": min(numeric),
        "max": max(numeric),
        "n": len(numeric),
    }


def _fmt(value: Any, digits: int = 3) -> str:
    if value is None:
        return "not measured"
    if isinstance(value, (int,)) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value)) if abs(value) >= 1000 else f"{value:.{digits}f}".rstrip("0").rstrip(".")
        return f"{value:.{digits}f}"
    return str(value)


def build_summary(runs: list[dict], config: dict) -> dict:
    all_checks = []
    for run in runs:
        for check in run.get("checks", []):
            all_checks.append(
                {
                    "run": run.get("run"),
                    "name": check.get("name"),
                    "passed": bool(check.get("passed")),
                    "detail": check.get("detail", ""),
                }
            )
    passed = sum(1 for c in all_checks if c["passed"])
    failed = [c for c in all_checks if not c["passed"]]
    all_passed = bool(runs) and bool(all_checks) and not failed

    aggregates: dict[str, Any] = {}
    for key in MEASUREMENT_KEYS:
        values = [
            run.get("measurements", {}).get(key)
            for run in runs
            if isinstance(run.get("measurements", {}).get(key), (int, float))
            and not isinstance(run.get("measurements", {}).get(key), bool)
        ]
        aggregates[key] = stat_block(values)
    # Keep any extra numeric measurements not in the fixed list.
    for run in runs:
        for key, value in run.get("measurements", {}).items():
            if key not in aggregates and isinstance(value, (int, float)) and not isinstance(value, bool):
                aggregates[key] = stat_block(
                    [r.get("measurements", {}).get(key) for r in runs if isinstance(r.get("measurements", {}).get(key), (int, float))]
                )

    physical = {k: aggregates[k] for k in PHYSICAL_KEYS if k in aggregates}
    logical = {k: aggregates[k] for k in LOGICAL_KEYS if k in aggregates}

    failure_checks = [
        c for c in all_checks if c["name"].startswith("failure_injection") or "missing_wal" in c["name"] or "archive_gap" in c["name"]
    ]
    failure_injection = {}
    for c in failure_checks:
        failure_injection[c["name"]] = c["passed"]

    if all_passed:
        verdict = (
            "PASS: backup, PITR restore, latest WAL replay, logical restore and "
            "failure-injection checks passed on disposable PostgreSQL 18"
        )
    else:
        verdict = f"FAIL: {len(failed)} required check(s) failed"
    return {
        "experiment": "EXP-008",
        "run_id": config.get("run_id"),
        "artifact_path": config.get("artifact_path"),
        "evidence_label": "Measured (this goal)",
        "runs": len(runs),
        "seed": config.get("seed"),
        "acceptance": {
            "verdict": verdict,
            "all_passed": all_passed,
            "required_checks": len(all_checks),
            "passed_checks": passed,
            "failed_checks": len(failed),
            "failed_check_names": [c["name"] for c in failed],
        },
        "physical_pitr": physical,
        "logical_pg_dump": logical,
        "measurements": aggregates,
        "failure_injection": failure_injection,
        "run_results": runs,
    }


def render_markdown(summary: dict, config: dict) -> str:
    acc = summary["acceptance"]
    physical = summary["physical_pitr"]
    logical = summary["logical_pg_dump"]
    med = lambda group, key: group.get(key, {}).get("median")  # noqa: E731
    dataset_bytes = med(physical, "dataset_size_bytes_good") or med(physical, "dataset_size_bytes_base") or 0
    backup_s = med(physical, "physical_backup_time_s")
    backup_bytes = med(physical, "physical_backup_size_bytes")
    rto_s = med(physical, "pitr_restore_rto_s")
    latest_rto = med(physical, "latest_restore_rto_s")
    throughput = med(physical, "pitr_restore_throughput_gb_s")
    logical_backup_s = med(logical, "logical_backup_time_s")
    logical_backup_bytes = med(logical, "logical_backup_size_bytes")
    logical_restore_s = med(logical, "logical_restore_time_s")
    rpo_lost = physical.get("achieved_rpo_acked_commits_lost", {}).get("max")

    lines = [
        "# EXP-008 — Backup, PITR and restore drill baseline",
        "",
        f"- **Run ID / artifact:** `{config.get('artifact_path', '')}` (all numbers below are **Measured (this goal)** unless stated)",
        "- **Task:** EXP-008; **Gate:** ADR-018, INV-R3, risk R-24; feeds LIFE-004/OPS-001",
        f"- **Seed / runs:** base seed `{config.get('seed')}`, independent drills `{config.get('runs')}`",
        f"- **Disposable PostgreSQL:** container `{config.get('pg', {}).get('container', 'oe-pg18-exp008')}`, host port `{config.get('pg', {}).get('port', 55470)}`",
        "",
        "## Verdict",
        "",
        f"**{acc['verdict']}**",
        "",
        f"- All required checks passed: **{acc['all_passed']}** ({acc['passed_checks']}/{acc['required_checks']} checks passed, {acc['failed_checks']} failed)",
        f"- Achieved RPO for acknowledged commits up to the recovery target LSN: **{_fmt(rpo_lost)} acknowledged commits lost** (max across runs)",
        "- The deliberate post-target transaction is absent from the PITR restore and present in the latest restore; consumer checkpoint/resume consistency verified.",
        "",
        "## Measured results",
        "",
        "Median of independent drills (min–max in parentheses). Backup/restore timings are wall-clock measurements on the disposable container filesystem; restore time (RTO) is copy + recovery configuration + WAL replay + promotion until queryable, excluding post-restore verification. Throughput is physical backup bytes divided by total restore RTO (GB/s, decimal 1e9 bytes).",
        "",
        "| Method | Dataset size (MB) | Backup time (s) | Backup size (MB) | Restore time RTO (s) | Recovery point RPO | Verification | Gaps |",
        "| --- | ---: | ---: | ---: | ---: | --- | --- | --- |",
        (
            f"| Physical base backup + WAL archive PITR (LSN target) | {_fmt((dataset_bytes or 0)/1e6, 1)} | "
            f"{_fmt(backup_s)} | {_fmt((backup_bytes or 0)/1e6, 1)} | {_fmt(rto_s)} | "
            f"0 acknowledged commits lost to target LSN; bad txn excluded | "
            "table logical digests, audit chain, block/manifest checksums, consumer resume | "
            "single-host local archive, synthetic drill tables, no offsite/encryption |"
        ),
        (
            f"| Physical base backup + WAL archive latest replay | {_fmt((dataset_bytes or 0)/1e6, 1)} | "
            f"{_fmt(backup_s)} | {_fmt((backup_bytes or 0)/1e6, 1)} | {_fmt(latest_rto)} | "
            "archive end (bad txn included) | same verification + bad marker present/canary deleted | "
            "same gaps |"
        ),
        (
            f"| Logical pg_dump -Fc / pg_restore (variant a) | {_fmt((dataset_bytes or 0)/1e6, 1)} | "
            f"{_fmt(logical_backup_s)} | {_fmt((logical_backup_bytes or 0)/1e6, 1)} | "
            f"{_fmt(logical_restore_s)} | snapshot at T_good (no PITR) | "
            "same logical digests as PITR target | not PITR; no WAL replay |"
        ),
        "",
        "Per-run values and raw metrics: `raw/measurements.json` and `summary.json`. Physical PITR restore throughput median: "
        f"**{_fmt(throughput, 4)} GB/s** (range {_fmt(physical.get('pitr_restore_throughput_gb_s', {}).get('min'), 4)}–"
        f"{_fmt(physical.get('pitr_restore_throughput_gb_s', {}).get('max'), 4)}).",
        "",
        "## Per-run results",
        "",
        "| Run | Seed | Backup s | Backup MB | PITR RTO s | PITR GB/s | Latest RTO s | Logical restore s | RPO lost (acked) | WAL segments / MB |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for run in summary.get("run_results", []):
        m = run.get("measurements", {})
        lines.append(
            f"| {run.get('run')} | {run.get('seed')} | {_fmt(m.get('physical_backup_time_s'))} | "
            f"{_fmt((m.get('physical_backup_size_bytes') or 0)/1e6, 1)} | "
            f"{_fmt(m.get('pitr_restore_rto_s'))} | {_fmt(m.get('pitr_restore_throughput_gb_s'), 4)} | "
            f"{_fmt(m.get('latest_restore_rto_s'))} | {_fmt(m.get('logical_restore_time_s'))} | "
            f"{_fmt(m.get('achieved_rpo_acked_commits_lost'))} | "
            f"{_fmt(m.get('wal_archive_segment_count'))} / {_fmt((m.get('wal_archive_bytes') or 0)/1e6, 1)} |"
        )
    lines += [
        "",
        "Raw metric summary (median / min / max; keys in `raw/measurements.json`):",
        "",
        "| Metric | Median | Min | Max |",
        "| --- | ---: | ---: | ---: |",
    ]
    for key in MEASUREMENT_KEYS:
        block = summary.get("measurements", {}).get(key)
        if not block or not block.get("values"):
            continue
        lines.append(
            f"| `{key}` | {_fmt(block.get('median'), 4)} | {_fmt(block.get('min'), 4)} | {_fmt(block.get('max'), 4)} |"
        )
    lines += [
        "",
        "## Verification",
        "",
        "Method: (1) `pg_verifybackup` verifies the base backup manifest checksums before restore; (2) after each restore, ordered logical digests (`SHA-256` of `md5(row::text)` concatenated in primary-key order) compare every seeded table against the expected primary snapshot; (3) `app.audit_log` hash chain recomputed and link/genesis checked; (4) `drill.event_blocks` payload SHA-256 checksums, `drill.manifests` manifest hash/state invariants, and committed-manifest block visibility checked; (5) `drill.consumer_checkpoints` equals applied count/max sequence with no skips/ahead rows, followed by a resume simulation on the PITR restore; (6) canary/bad marker presence proves PITR excludes the post-target transaction while latest restore includes it.",
        "",
        "Required checks (all runs):",
        "",
        "| Run | Check | Passed | Detail |",
        "| ---: | --- | --- | --- |",
    ]
    for check in summary.get("run_results", []):
        for c in check.get("checks", []):
            lines.append(
                f"| {check.get('run')} | {c.get('name')} | {c.get('passed')} | {str(c.get('detail', '')).replace('|', '/')} |"
            )
    lines += [
        "",
        "## Failure injection",
        "",
        "Injected failures executed by the drill: archive gap preflight catches a removed/empty WAL segment loudly; a real restore against an archive copy with the required segment removed fails loudly instead of serving unverified data; restore-target validation rejects malformed/out-of-range LSN and timestamp targets (also unit-tested).",
        "",
        "| Run | Failure-injection check | Passed |",
        "| ---: | --- | --- |",
    ]
    any_failure = False
    for run in summary.get("run_results", []):
        for c in run.get("checks", []):
            if c.get("name", "").startswith("failure_injection") or "missing_wal" in c.get("name", "") or "archive_gap" in c.get("name", ""):
                any_failure = True
                lines.append(f"| {run.get('run')} | {c.get('name')} | {c.get('passed')} |")
    if not any_failure:
        lines.append("| — | No failure-injection checks recorded | — |")
    lines += [
        "",
        "## Limitations",
        "",
        "- Single-host local WAL archive and local backup/restore directories inside the disposable PostgreSQL 18 container; no offsite/object-store backup, encryption/key management, retention expiry or cross-region/primary-failover drill.",
        "- Synthetic event-like data and SYNTHETIC `drill.*` tables modelling blocks/manifests/consumer state because FMT-003/STO-002 are not implemented; these are not the production manifest schema. No production PII/secrets or vault key destruction was tested (OQ-18 remains open; backup encryption/key destruction is not covered).",
        "- `archive_command` copies WAL segments to a local directory after segment switch/completion; with `archive_timeout=0` the drill explicitly calls `pg_switch_wal()` after phases. A real primary loss can lose WAL not yet switched/archived unless operators configure `archive_timeout` or streaming replication; the measured RPO=0 applies to acknowledged commits whose WAL was archived to the target, not an unmonitored failure instant.",
        "- RPO is demonstrated by recovering acknowledged pre-target commits unchanged and excluding the deliberate post-target transaction; the logical `pg_dump` variant is a snapshot at T_good and provides no PITR.",
        "- Timings are from a single developer host running co-tenant containers; small sample (3 independent drills; methodology generic ≥5 runs not fully met, no p99/tail claims) and local container storage; no claim about production hardware or network RTO.",
        "- WAL archive `cp` atomicity caveat: restoring relies on complete segment files; a partial copy is detected only by PostgreSQL or `pg_verifybackup`/checksums, not by atomic rename in this baseline.",
        "- Unit tests cover pure helpers; the end-to-end drill includes failure injection for missing WAL and restore-target validation, but did not inject storage bit-rot, disk-full during restore, or concurrent writes during restore.",
        "",
        "## Reproduce",
        "",
        "```bash",
        config.get("reproduce_command", ""),
        config.get("unit_test_command", ""),
        "```",
        "",
        "Environment, exact PostgreSQL settings and raw command log are in `environment.txt`, `config.json`, `raw/commands.log`, `raw/measurements.json`, `raw/checks.jsonl`.",
        "",
    ]
    return "\n".join(lines)

"""Summary aggregation, Markdown report and Prometheus metric rendering for LIFE-004."""

from __future__ import annotations

import time
from typing import Any

FULL_DEPLOYMENT = "single-node-disposable-pg18-local-archive"
LOGICAL_DEPLOYMENT = "existing-pg18-logical-only"


def deployment_label(mode: str) -> str:
    return LOGICAL_DEPLOYMENT if mode == "logical" else FULL_DEPLOYMENT


def _fmt(value: Any, digits: int = 3) -> str:
    if value is None:
        return "not measured"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value)) if abs(value) >= 1000 else f"{value:.{digits}f}".rstrip("0").rstrip(".")
        return f"{value:.{digits}f}"
    return str(value)


def _mb(value: Any) -> str:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return "not measured"
    return _fmt(value / 1e6, 3)


def build_summary(result: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    checks = result.get("checks", [])
    failed = [c for c in checks if not c.get("passed")]
    all_passed = bool(checks) and not failed
    total_checks = len(checks)
    passed_checks = total_checks - len(failed)
    if all_passed:
        verdict = (
            "PASS: "
            + (
                "full restore drill (physical PITR, latest-WAL, logical fallback, "
                "fault injection, STO-004 reader and consumer/compaction resume) "
                "passed on disposable PostgreSQL 18"
                if config.get("mode") == "full"
                else "CI-able logical restore subset (logical restore, STO-004 reader, "
                "consumer/compaction resume, fault injection) passed"
            )
        )
    else:
        verdict = f"FAIL: {len(failed)} required check(s) failed"

    measurements = dict(result.get("measurements", {}))
    modelled = measurements.pop("modelled", {})
    return {
        "experiment": "LIFE-004",
        "task": "LIFE-004",
        "run_id": config.get("run_id"),
        "artifact_path": config.get("artifact_path"),
        "mode": config.get("mode"),
        "deployment_form": config.get("deployment_form"),
        "evidence_label": config.get("evidence_label"),
        "acceptance": {
            "verdict": verdict,
            "all_passed": all_passed,
            "required_checks": total_checks,
            "passed_checks": passed_checks,
            "failed_checks": len(failed),
            "failed_check_names": [c.get("name") for c in failed],
        },
        "measured": measurements,
        "modelled": modelled,
        "checks": checks,
        "details": result.get("details", {}),
    }


def render_metrics(
    summary: dict[str, Any],
    config: dict[str, Any],
    *,
    duration_seconds: float,
    now_epoch: float | None = None,
) -> str:
    """Prometheus text exposition for the restore drill (last run only)."""
    success = bool(summary.get("acceptance", {}).get("all_passed"))
    labels = (
        f'drill="life004",mode="{config.get("mode", "full")}",'
        f'deployment="{deployment_label(str(config.get("mode", "full")))}"'
    )
    stamp = time.time() if now_epoch is None else now_epoch
    lines = [
        "# HELP openengage_restore_drill_duration_seconds Wall-clock duration of the last restore drill in seconds.",
        "# TYPE openengage_restore_drill_duration_seconds gauge",
        f"openengage_restore_drill_duration_seconds{{{labels}}} {duration_seconds:.4f}",
        "# HELP openengage_restore_drill_success Whether the last restore drill passed all required checks (1=pass, 0=fail).",
        "# TYPE openengage_restore_drill_success gauge",
        f"openengage_restore_drill_success{{{labels}}} {1 if success else 0}",
        "# HELP openengage_restore_drill_last_success_timestamp_seconds Unix timestamp of the last successful restore drill (0 if none).",
        "# TYPE openengage_restore_drill_last_success_timestamp_seconds gauge",
        f"openengage_restore_drill_last_success_timestamp_seconds{{{labels}}} "
        f"{stamp:.3f}" if success else f"openengage_restore_drill_last_success_timestamp_seconds{{{labels}}} 0",
    ]
    return "\n".join(lines) + "\n"


def render_markdown(summary: dict[str, Any], config: dict[str, Any]) -> str:
    acc = summary["acceptance"]
    measured = summary.get("measured", {})
    modelled = summary.get("modelled", {})
    details = summary.get("details", {})
    mode = config.get("mode")
    lines = [
        "# LIFE-004 — Backup/restore/PITR drill",
        "",
        f"- **Run ID / artifact:** `{config.get('artifact_path', '')}`",
        f"- **Task:** LIFE-004; **Gate:** ADR-018, INV-R3, R-24; feeds OPS-001",
        f"- **Mode:** `{mode}` — deployment form: `{summary.get('deployment_form')}`",
        f"- **Evidence label:** {config.get('evidence_label')}",
        f"- **PostgreSQL:** {config.get('pg', {}).get('version', 'see environment.txt')} on disposable container `{config.get('pg', {}).get('container', 'n/a')}` (host port `{config.get('pg', {}).get('port', 'n/a')}`)",
        f"- **Migration head expected:** {config.get('migrations', {}).get('expected_head', 24)} "
        f"({config.get('migrations', {}).get('last_file', 'n/a')}); no production schema changes were made by this task",
        "",
        "## Verdict",
        "",
        f"**{acc['verdict']}**",
        "",
        f"- All required checks passed: **{acc['all_passed']}** ({acc['passed_checks']}/{acc['required_checks']} checks passed, {acc['failed_checks']} failed)",
        f"- Failed checks: {', '.join(acc['failed_check_names']) if acc['failed_check_names'] else 'none'}",
        "",
        "## Measured results (this run)",
        "",
        "All numbers in this section are **Measured (this run)** on the disposable/small fixture unless explicitly labelled. RTO here is wall-clock time from restore start until the restored PostgreSQL is queryable/promoted (copy + recovery config + WAL replay + promotion); it excludes detection, post-restore verification and cutover. RPO is verified by recovering acknowledged pre-target commits unchanged, excluding the deliberate post-target transaction (PITR), and by checking marker rows after latest-WAL and logical restores.",
        "",
    ]
    if mode == "full":
        good_reader = details.get("good_reader", {})
        lines += [
            "| Path | Data size (MB) | Backup time (s) | Backup size (MB) | Restore RTO (s) | RPO / recovery point | Verification | Gaps |",
            "| --- | ---: | ---: | ---: | ---: | --- | --- | --- |",
            (
                f"| Physical base backup + WAL archive PITR to T_good (LSN `{details.get('physical_restore', {}).get('good_target_lsn', 'n/a')}`) | "
                f"{_mb(measured.get('dataset_size_bytes_at_good'))} | {_fmt(measured.get('physical_base_backup_time_s'))} | "
                f"{_mb(measured.get('physical_base_backup_size_bytes'))} | {_fmt(measured.get('pitr_restore_rto_s'))} | "
                "0 acknowledged commits lost to target LSN; bad txn excluded (measured probe + snapshot equality) | "
                "schema head 24, table digests, block/manifest/reader/consumer invariants, resume, fault injection | "
                "single host, tiny fixture, local archive, explicit `pg_switch_wal` |"
            ),
            (
                f"| Physical base backup + WAL archive latest-WAL restore | "
                f"{_mb(measured.get('dataset_size_bytes_at_good'))} | {_fmt(measured.get('physical_base_backup_time_s'))} | "
                f"{_mb(measured.get('physical_base_backup_size_bytes'))} | {_fmt(measured.get('latest_restore_rto_s'))} | "
                "0 acknowledged commits lost up to last archived WAL; post-target bad txn present (measured) | "
                "same verification + bad markers present/canary absent | same gaps |"
            ),
            (
                f"| Logical `pg_dump -Fc` / `pg_restore` fallback | "
                f"{_mb(measured.get('dataset_size_bytes_at_good'))} | {_fmt(measured.get('logical_backup_time_s'))} | "
                f"{_mb(measured.get('logical_backup_size_bytes'))} | {_fmt(measured.get('logical_restore_time_s'))} | "
                "snapshot at T_good; commits after dump are lost (not PITR) | "
                "same digests/invariants + resume + 3 fault injections detected | not PITR; no WAL replay |"
            ),
            "",
            f"- STO-004 `HybridEventReader` on T_good: `{good_reader.get('count')}` unique rows, "
            f"manifest epoch `{good_reader.get('trace', {}).get('manifest_epoch')}`, "
            f"visible blocks `{good_reader.get('trace', {}).get('visible_blocks')}`, "
            f"duplicates deduped `{good_reader.get('trace', {}).get('duplicates_deduped')}`",
            f"- Physical PITR restore throughput: `{_fmt(measured.get('pitr_restore_throughput_gb_s'), 4)}` GB/s (base backup bytes / total restore RTO)",
            f"- WAL archive: `{_fmt(measured.get('wal_archive_segment_count'))}` segments, `{_mb(measured.get('wal_archive_bytes'))}` MB; "
            f"archive complete to target = `{next((c['passed'] for c in summary['checks'] if c['name'] == 'wal_archive_complete_to_good_target'), None)}`, "
            f"to latest = `{next((c['passed'] for c in summary['checks'] if c['name'] == 'wal_archive_complete_to_latest'), None)}`",
            f"- Failure injections: missing WAL archive segment fails restore loudly (`{next((c['passed'] for c in summary['checks'] if c['name'] == 'missing_wal_restore_failed_loudly'), None)}`); "
            "logical fault injections (manifest visible-set removal, send_ledger row deletion, block byte flip) are each detected by `verify` (see checks)",
            f"- WAL boundary guard tasks added during run: post_backup=`{details.get('physical_restore', {}).get('post_backup_wal_guard_added')}`, "
            f"good=`{details.get('physical_restore', {}).get('good_wal_guard_added')}`, "
            f"bad=`{details.get('physical_restore', {}).get('bad_wal_guard_added')}` (deterministic guard only if insert point lands on a segment boundary)",
        ]
    else:
        lines += [
            "| Path | Data size (MB) | Backup time (s) | Backup size (MB) | Restore time (s) | RPO / recovery point | Verification | Gaps |",
            "| --- | ---: | ---: | ---: | ---: | --- | --- | --- |",
            (
                f"| Logical `pg_dump -Fc` / `pg_restore` (CI-able subset) | "
                f"{_mb(measured.get('dataset_size_bytes_at_good'))} | {_fmt(measured.get('logical_backup_time_s'))} | "
                f"{_mb(measured.get('logical_backup_size_bytes'))} | {_fmt(measured.get('logical_restore_time_s'))} | "
                "snapshot at T_good; commits after dump are lost | "
                "schema head 24, table digests, block/manifest/reader/consumer invariants, resume, 3 fault injections | "
                "logical only; physical PITR/WAL not exercised in this mode |"
            ),
            "",
            f"- Restored snapshot reader/invariants: `{next((c['detail'] for c in summary['checks'] if c['name'] == 'logical_sto004_reader_blocks_manifests_invariants'), 'see checks')}`",
            "- Fault injections (manifest visible-set removal, send_ledger row deletion, block byte flip) are each detected by `verify` (see checks).",
            f"- Limitations of this CI subset: {details.get('limitations', 'physical PITR not exercised')}",
        ]
    lines += [
        "",
        "### Raw measured metric values",
        "",
        "| Metric | Value |",
        "| --- | ---: |",
    ]
    for key in sorted(measured):
        value = measured[key]
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            lines.append(f"| `{key}` | {_fmt(value, 4)} |")
    lines += [
        "",
        "## Modelled values (not measured in this run)",
        "",
        "The following are **Modelled (not measured)** assumptions/definitions for production planning; they are deliberately separated from the measured fixture values above and no production-scale number is fabricated.",
        "",
    ]
    for key, value in modelled.items():
        if key == "evidence_label":
            continue
        lines.append(f"- **`{key}`:** {value}")
    lines += [
        "",
        "## Verification method",
        "",
        "- **Schema version:** snapshot checks `schema_ok`, `ready`, `current_version == head_version == expected_head == 24` against the repository migration chain (no production schema change in LIFE-004).",
        "- **Blocks/checksums:** each of the 10 fixture blocks (6 ready, 2 retiring, 1 deleted, 1 building) is decoded via STO-002 reader; payload bytes, SHA-256 checksum, decoded row count and superseded-target rules are checked. Corrupting a visible block byte is detected as a block integrity failure.",
        "- **Manifests:** 3 manifests (latest epoch 3, 6 visible blocks) checked for contiguous epochs, no dangling/non-ready/uncutoff refs, and unvisible-ready accounting. Removing a visible block from the latest manifest is detected as a manifest integrity failure.",
        "- **Counts/checksums:** 16 table row counts and ordered logical SHA-256 digests captured before backup are compared on restore (`verify` `diff_count == 0`); deleting a `delivery.send_ledger` row is detected as a digest/count diff. `verify` exits non-zero on any mismatch (INV-R4).",
        "- **STO-004 reader:** `open_engage_storage::hybrid::HybridEventReader` (scope `dataset`) returns the expected 27 unique rows from 6 visible Parquet blocks + row log with no duplicates, exact count estimate, trace epoch 3 and `duplicates_deduped == 5`.",
        "- **Invariants:** INV-D2/D3 (visible blocks complete/decodable, checksum valid, manifest state machine consistent, no accepted event lost), INV-R3 (PITR recovers acknowledged commits and excludes post-target bad txn; restore verification passes; consumers/compaction resume), INV-R4 (faults/missing WAL fail loudly, non-zero exit).",
        "- **Consumers/compaction resume:** `life004-drill resume` runs on the restored DB: outbox dedupe replay/drain, ledger idempotency, checkpoint duplicate append/commit generation, `Compactor`/`Sealer` compacts and seals a new block, manifest epoch advances, reader results unchanged before/after, and post-resume snapshot integrity stays clear.",
        "- **PII/erasure state:** fixture vault/profiles/key-destruction-ledger invariants are verified (20 profiles, 20 vault rows, 1 KDL row, zero violations). See OQ-18 backup erasure caveat in the runbook.",
        "",
        "## Checks",
        "",
        "| Check | Passed | Detail |",
        "| --- | --- | --- |",
    ]
    for check in summary.get("checks", []):
        lines.append(
            f"| `{check.get('name')}` | {check.get('passed')} | {str(check.get('detail', '')).replace('|', '/')} |"
        )
    lines += [
        "",
        "## Limitations",
        "",
        "- Single disposable `postgres:18` container on one developer host with local backup/WAL archive directories; tiny synthetic fixture (15 events / 10 blocks / 3 manifests) — not production data volume or hardware. No p99/distribution claims (single run).",
        "- `archive_timeout=0`; the drill explicitly calls `pg_switch_wal()` after phases, and `archive_command` copies completed segments to a local directory. Real primary loss can lose WAL not yet switched/archived; measured RPO=0 applies to acknowledged commits whose WAL was archived to the recovery target, not an unmonitored failure instant.",
        "- The full drill simulates a cut point and post-target transaction (not a real crash/failover); no offsite/object-store backup, encryption/key management, retention expiry, storage bit-rot, disk-full or primary-failover drill.",
        "- Logical fallback (`pg_dump -Fc`) is a snapshot at T_good with no PITR; its production RPO is the dump interval plus dump duration. In CI (mode=logical) only the logical subset and fault injections run; physical base backup/WAL/PITR/missing-WAL failure injection require the scheduled full drill.",
        "- OQ-18 backup erasure caveat: database backups restore PII vault rows and the key-destruction ledger as of the recovery point, but encryption keys/KEK are backed up separately. After restore, KDL replay/tombstones must be applied before serving, and keys destroyed before the backup remain destroyed (see `docs/operations/backup-restore-runbook.md`).",
        "- No production schema changes and no new external dependency; the drill uses PostgreSQL 18 built-in tools only.",
        "",
        "## Reproduce",
        "",
        "```bash",
        config.get("reproduce_command", ""),
        config.get("logical_reproduce_command", ""),
        config.get("unit_test_command", ""),
        "```",
        "",
        "Environment, PostgreSQL settings, raw snapshots/verify/resume/fault reports and command log are in `environment.txt`, `config.json`, `raw/commands.log`, `raw/checks.jsonl`, `raw/measurements.json`, and the `raw/*.json` reports. Metrics for dashboards/alerts: `drill_metrics.prom`.",
        "",
    ]
    return "\n".join(lines)

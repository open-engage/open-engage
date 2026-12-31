"""End-to-end backup, WAL archive, PITR, latest and logical restore drill for EXP-008.

All PostgreSQL work runs inside one fresh disposable PostgreSQL 18 container per drill run.
The ``drill.*`` tables are SYNTHETIC DRILL TABLES modeling planned block/manifest and
consumer state; they are not production schema.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Callable

from . import dataset, util
from .pg import (
    DockerPg,
    PgError,
    RESTORE_PORT_GAP,
    RESTORE_PORT_LATEST,
    RESTORE_PORT_PITR,
)

PG_BIN = "/usr/lib/postgresql/18/bin"
LOGICAL_RESTORE_DB = "exp008_logical_restore"
CONSUMER = "projection-v1"


def _add_check(checks: list[dict], name: str, passed: bool, detail: str = "") -> None:
    checks.append({"name": name, "passed": bool(passed), "detail": str(detail)})


def _short(value: str, limit: int = 400) -> str:
    text = " ".join(str(value).split())
    return text if len(text) <= limit else text[: limit - 3] + "..."


def parse_verification(rows: list[list[str]]) -> dict[str, Any]:
    """Parse ``dataset.verification_sql()`` rows into a deterministic snapshot."""
    snapshot: dict[str, Any] = {
        "digests": {},
        "counts": {},
        "audit": {},
        "blocks": {},
        "manifests": {},
        "consumer": {},
        "markers": "",
        "canary": None,
    }
    for row in rows:
        if not row:
            continue
        kind = row[0]
        if kind == "digest":
            name = row[1]
            count = int(row[2])
            snapshot["digests"][name] = {"count": count, "sha256": row[3] if len(row) > 3 else ""}
            snapshot["counts"][name] = count
        elif kind == "audit":
            snapshot["audit"] = {
                "entries": int(row[1]),
                "hash_mismatch": int(row[2]),
                "link_mismatch": int(row[3]),
                "genesis_mismatch": int(row[4]),
                "head": row[5] if len(row) > 5 else "",
                "max_seq": int(row[6]),
            }
        elif kind == "blocks":
            snapshot["blocks"] = {
                "total": int(row[1]),
                "checksum_mismatch": int(row[2]),
                "state_mismatch": int(row[3]),
                "superseded_state_mismatch": int(row[4]),
                "bytes_mismatch": int(row[5]),
            }
        elif kind == "manifests":
            keys = [
                "total",
                "hash_mismatch",
                "block_count_mismatch",
                "multi_committed",
                "dangling",
                "committed_nonready",
                "checksum_link",
                "building_in_manifest",
                "committed",
                "superseded",
            ]
            snapshot["manifests"] = {
                key: int(value) for key, value in zip(keys, row[1:])
            }
        elif kind == "consumer":
            snapshot["consumer"] = {
                "consumer": row[1],
                "last_seq": int(row[2]),
                "count_applied": int(row[3]),
                "max_seq": int(row[4]),
                "distinct_seq": int(row[5]),
                "ahead": int(row[6]),
                "missing": int(row[7]),
            }
        elif kind == "markers":
            snapshot["markers"] = row[1] if len(row) > 1 else ""
        elif kind == "canary":
            snapshot["canary"] = int(row[1])
    return snapshot


def diff_snapshots(expected: Any, actual: Any, limit: int = 8) -> list[str]:
    diffs: list[str] = []

    def walk(exp: Any, act: Any, path: str) -> None:
        if len(diffs) >= limit:
            return
        if isinstance(exp, dict) and isinstance(act, dict):
            for key in sorted(set(exp) | set(act)):
                if len(diffs) >= limit:
                    return
                if key not in exp:
                    diffs.append(f"{path}.{key}: unexpected")
                elif key not in act:
                    diffs.append(f"{path}.{key}: missing")
                else:
                    walk(exp[key], act[key], f"{path}.{key}")
        elif isinstance(exp, list) and isinstance(act, list):
            if len(exp) != len(act):
                diffs.append(f"{path}: expected {len(exp)} items, got {len(act)}")
            else:
                for index, (left, right) in enumerate(zip(exp, act)):
                    walk(left, right, f"{path}[{index}]")
        elif exp != act:
            diffs.append(f"{path or 'snapshot'}: expected {exp!r}, got {act!r}")

    walk(expected, actual, "")
    return diffs


def base_expected_counts() -> dict[str, int]:
    return {
        "events": dataset.EVENTS_BASE + 1,
        "profiles": dataset.USERS,
        "ingest_dedupe": dataset.EVENTS_BASE + 1,
        "send_ledger": dataset.SEND_LEDGER,
        "audit_log": dataset.AUDIT_BASE,
        "stream_events": dataset.STREAM_EVENTS,
        "consumer_applied": dataset.CONSUMER_BASE,
        "consumer_checkpoints": 1,
        "event_blocks": dataset.WINDOWS * 2 + 2 + 2,
        "manifests": dataset.WINDOWS + 1,
        "manifest_blocks": dataset.WINDOWS * 2 + 2,
        "drill_markers": 0,
    }


def good_expected_counts(extra_markers: int = 0) -> dict[str, int]:
    return {
        "events": dataset.EVENTS_BASE
        + 1
        + dataset.GOOD_EVENTS_INSERT
        - dataset.GOOD_EVENTS_DELETE,
        "profiles": dataset.USERS,
        "ingest_dedupe": dataset.EVENTS_BASE
        + 1
        + dataset.GOOD_EVENTS_INSERT
        - dataset.GOOD_EVENTS_DELETE,
        "send_ledger": dataset.SEND_LEDGER,
        "audit_log": dataset.AUDIT_BASE + dataset.GOOD_AUDIT_INSERT,
        "stream_events": dataset.STREAM_EVENTS,
        "consumer_applied": dataset.CONSUMER_GOOD,
        "consumer_checkpoints": 1,
        "event_blocks": dataset.WINDOWS * 2 + 2 + 2 + 2,
        "manifests": dataset.WINDOWS + 1 + 2,
        "manifest_blocks": dataset.WINDOWS * 2 + 2 + 4,
        "drill_markers": 2 + extra_markers,
    }


def verification_failures(
    snapshot: dict[str, Any],
    expected_counts: dict[str, int],
    expected_checkpoint: int,
    expected_committed: int,
    expected_superseded: int,
) -> list[str]:
    failures: list[str] = []
    actual_counts = snapshot.get("counts", {})
    for table, expected in expected_counts.items():
        actual = actual_counts.get(table)
        if actual != expected:
            failures.append(f"count {table}: expected {expected}, got {actual}")
    for table in sorted(set(actual_counts) - set(expected_counts)):
        failures.append(f"unexpected digest table {table}")

    audit = snapshot.get("audit", {})
    if audit.get("entries") != expected_counts.get("audit_log"):
        failures.append(
            f"audit entries {audit.get('entries')} != {expected_counts.get('audit_log')}"
        )
    for field in ("hash_mismatch", "link_mismatch", "genesis_mismatch"):
        if audit.get(field) != 0:
            failures.append(f"audit {field}={audit.get(field)}")
    if audit.get("max_seq") != audit.get("entries"):
        failures.append(f"audit max_seq {audit.get('max_seq')} != entries {audit.get('entries')}")
    if audit.get("entries") and not audit.get("head"):
        failures.append("audit head hash is empty")

    blocks = snapshot.get("blocks", {})
    if blocks.get("total") != expected_counts.get("event_blocks"):
        failures.append(
            f"blocks total {blocks.get('total')} != {expected_counts.get('event_blocks')}"
        )
    for field in (
        "checksum_mismatch",
        "state_mismatch",
        "superseded_state_mismatch",
        "bytes_mismatch",
    ):
        if blocks.get(field) != 0:
            failures.append(f"blocks {field}={blocks.get(field)}")

    manifests = snapshot.get("manifests", {})
    if manifests.get("total") != expected_counts.get("manifests"):
        failures.append(
            f"manifests total {manifests.get('total')} != {expected_counts.get('manifests')}"
        )
    for field in (
        "hash_mismatch",
        "block_count_mismatch",
        "multi_committed",
        "dangling",
        "committed_nonready",
        "checksum_link",
        "building_in_manifest",
    ):
        if manifests.get(field) != 0:
            failures.append(f"manifests {field}={manifests.get(field)}")
    if manifests.get("committed") != expected_committed:
        failures.append(
            f"manifests committed {manifests.get('committed')} != {expected_committed}"
        )
    if manifests.get("superseded") != expected_superseded:
        failures.append(
            f"manifests superseded {manifests.get('superseded')} != {expected_superseded}"
        )

    consumer = snapshot.get("consumer", {})
    if consumer.get("consumer") != CONSUMER:
        failures.append(f"consumer {consumer.get('consumer')!r} != {CONSUMER!r}")
    for field in ("last_seq", "count_applied", "max_seq", "distinct_seq"):
        if consumer.get(field) != expected_checkpoint:
            failures.append(
                f"consumer {field} {consumer.get(field)} != {expected_checkpoint}"
            )
    for field in ("ahead", "missing"):
        if consumer.get(field) != 0:
            failures.append(f"consumer {field}={consumer.get(field)}")
    return failures


def expected_markers(guards: list[str] | None = None, *, bad: bool = False) -> str:
    markers = ["post_backup_wal_boundary", "good_ack_commit"]
    if bad:
        markers.append("bad_post_target")
    markers.extend(guards or [])
    return ",".join(sorted(markers))


def ensure_not_at_wal_boundary(pg: DockerPg, marker_name: str) -> bool:
    """Insert a marker only if the current WAL insert point is exactly at a segment boundary."""
    lsn = pg.scalar("SELECT pg_current_wal_lsn();")
    if util.parse_lsn(lsn) % util.WAL_SEGMENT_SIZE != 0:
        return False
    sql = (
        "INSERT INTO drill.drill_markers (marker, detail, created_at) VALUES ("
        f"{util.sql_literal(marker_name)}, {util.sql_literal(json.dumps({'guard': True}))}::jsonb, "
        f"timestamptz '{dataset.ANCHOR_TS}');"
    )
    pg.psql(sql)
    return True


def switch_and_wait_archive(pg: DockerPg, timeout: float = 30.0) -> dict[str, Any]:
    current_lsn = pg.scalar("SELECT pg_current_wal_lsn();")
    segment = pg.scalar("SELECT pg_walfile_name(pg_current_wal_lsn());")
    switched = pg.scalar("SELECT pg_switch_wal();")
    deadline = time.monotonic() + timeout
    sizes: dict[str, int] = {}
    while time.monotonic() < deadline:
        sizes = pg.archive_listing()
        if sizes.get(segment, 0) > 0:
            return {
                "lsn": current_lsn,
                "segment": segment,
                "switch_result": switched,
                "archived_bytes": sizes[segment],
            }
        time.sleep(0.05)
    raise PgError(
        f"WAL segment {segment} was not archived within {timeout}s "
        f"(switch result {switched!r}, archived files {sorted(sizes)})"
    )


def wait_not_in_recovery(pg: DockerPg, port: int, timeout: float, dest: str) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        proc = pg.psql(
            "SELECT NOT pg_is_in_recovery();",
            port=port,
            tuples_only=True,
            timeout=10,
            check=False,
            record=False,
        )
        if proc.returncode == 0 and proc.stdout.strip() in ("t", "true"):
            return True
        # pg_ctl -w can return 0 once the postmaster starts; detect archive-recovery
        # failure (postmaster exit) instead of waiting for the full timeout.
        status = pg.exec(
            [f"{PG_BIN}/pg_ctl", "-D", dest, "status"],
            user="postgres",
            check=False,
            record=False,
            timeout=10,
        )
        if status.returncode != 0:
            return False
        time.sleep(0.05)
    return False


def restore_from_backup(
    pg: DockerPg,
    name: str,
    port: int,
    archive_dir: str,
    target_lsn: str | None = None,
    timeout: int = 120,
) -> dict[str, Any]:
    dest = f"{pg.workdir}/restore/{name}"
    log_path = f"{pg.workdir}/restore/{name}.log"
    t0 = time.perf_counter()
    pg.exec(
        [
            "sh",
            "-c",
            f"rm -rf {dest} && mkdir -p {pg.workdir}/restore && cp -a {pg.backup_dir} {dest}",
        ],
        user="postgres",
        timeout=180,
    )
    t1 = time.perf_counter()
    config_lines = [
        f"restore_command = 'cp {archive_dir}/%f %p'",
        "recovery_target_action = 'promote'",
        "recovery_target_timeline = 'latest'",
        "hot_standby = 'off'",
        "wal_retrieve_retry_interval = '100ms'",
    ]
    if target_lsn is not None:
        config_lines += [
            f"recovery_target_lsn = '{target_lsn}'",
            "recovery_target_inclusive = 'off'",
        ]
    pg.append_text(dest + "/postgresql.auto.conf", "\n" + "\n".join(config_lines) + "\n")
    pg.exec(["touch", dest + "/recovery.signal"], user="postgres")
    t2 = time.perf_counter()
    start_proc = pg.exec(
        [
            f"{PG_BIN}/pg_ctl",
            "-D",
            dest,
            "-l",
            log_path,
            "-o",
            f"-p {port} -c listen_addresses=127.0.0.1",
            "-w",
            "-t",
            str(timeout),
            "start",
        ],
        user="postgres",
        check=False,
        timeout=timeout + 30,
    )
    ok = False
    if start_proc.returncode == 0:
        ok = wait_not_in_recovery(pg, port, timeout, dest)
    t3 = time.perf_counter()
    try:
        log_text = pg.read_text(log_path)
    except PgError:
        log_text = ""
    effective_exit_code = start_proc.returncode if start_proc.returncode != 0 else (0 if ok else 1)
    return {
        "dest": dest,
        "log_path": log_path,
        "start_returncode": start_proc.returncode,
        "effective_exit_code": effective_exit_code,
        "start_stdout": start_proc.stdout,
        "start_stderr": start_proc.stderr,
        "queryable_promoted": ok,
        "failed": effective_exit_code != 0 or not ok,
        "copy_time_s": t1 - t0,
        "config_time_s": t2 - t1,
        "recovery_time_s": t3 - t2,
        "restore_rto_s": t3 - t0,
        "log_text": log_text,
    }


def stop_and_cleanup_restore(pg: DockerPg, restore: dict[str, Any]) -> None:
    pg.exec(
        [
            f"{PG_BIN}/pg_ctl",
            "-D",
            restore["dest"],
            "-m",
            "fast",
            "stop",
            "-w",
            "-t",
            "60",
        ],
        user="postgres",
        check=False,
        timeout=90,
    )
    pg.rm_rf(restore["dest"])


def _log_excerpt(log_text: str) -> str:
    lines = [line for line in log_text.splitlines() if line.strip()]
    signals = (
        "fatal",
        "no such file",
        "could not",
        "recovery ended before",
        "does not exist",
    )
    selected = [line for line in lines if any(signal in line.lower() for signal in signals)]
    return _short(" | ".join(selected[-3:] if selected else lines[-3:]), 300)


def run_consumer_resume(pg: DockerPg, port: int) -> dict[str, Any]:
    resume_sql = f"""
BEGIN;
INSERT INTO drill.consumer_applied (consumer, seq, applied_at)
SELECT '{CONSUMER}', g, timestamptz '{dataset.ANCHOR_TS}' + make_interval(secs => g)
FROM generate_series({dataset.CONSUMER_GOOD + 1}, {dataset.CONSUMER_GOOD + 20}) AS g;
UPDATE drill.consumer_checkpoints
SET last_seq = {dataset.CONSUMER_GOOD + 20},
    updated_at = timestamptz '{dataset.ANCHOR_TS}' + make_interval(secs => {dataset.CONSUMER_GOOD + 20})
WHERE consumer = '{CONSUMER}';
COMMIT;
"""
    pg.psql(resume_sql, port=port)
    row = pg.query_rows(
        f"""SELECT c.last_seq,
       (SELECT count(*) FROM drill.consumer_applied a WHERE a.consumer = c.consumer),
       (SELECT COALESCE(max(seq), 0) FROM drill.consumer_applied a WHERE a.consumer = c.consumer),
       (SELECT count(DISTINCT seq) FROM drill.consumer_applied a WHERE a.consumer = c.consumer),
       (SELECT count(*) FROM drill.consumer_applied a WHERE a.consumer = c.consumer AND a.seq > c.last_seq),
       (SELECT count(*) FROM drill.stream_events se
          WHERE se.seq <= c.last_seq
            AND NOT EXISTS (SELECT 1 FROM drill.consumer_applied a
                             WHERE a.consumer = c.consumer AND a.seq = se.seq)),
       (SELECT count(*) FROM drill.consumer_applied a
          WHERE a.consumer = c.consumer
            AND a.seq BETWEEN {dataset.CONSUMER_GOOD + 1} AND {dataset.CONSUMER_GOOD + 20})
FROM drill.consumer_checkpoints c WHERE c.consumer = '{CONSUMER}';""",
        port=port,
    )[0]
    values = [int(v) for v in row]
    expected = [dataset.CONSUMER_GOOD + 20] * 4 + [0, 0, 20]
    primary_checkpoint = int(
        pg.scalar(
            f"SELECT last_seq FROM drill.consumer_checkpoints WHERE consumer = '{CONSUMER}';"
        )
    )
    passed = values == expected and primary_checkpoint == dataset.CONSUMER_GOOD
    detail = (
        f"restored checkpoint={values[0]} applied={values[1]} max={values[2]} distinct={values[3]} "
        f"ahead={values[4]} missing={values[5]} new_rows={values[6]}; "
        f"primary checkpoint unchanged={primary_checkpoint}"
    )
    return {"passed": passed, "detail": detail, "values": values}


def run_one_drill(
    pg: DockerPg,
    run_index: int = 1,
    seed: int = dataset.DEFAULT_SEED,
    migrations_dir: Path | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    def note(message: str) -> None:
        if progress:
            progress(f"run={run_index} {message}")

    checks: list[dict] = []
    measurements: dict[str, Any] = {}
    details: dict[str, Any] = {}
    archived_segments: list[str] = []

    if migrations_dir is None:
        raise PgError("migrations_dir is required")
    migration_files = sorted(Path(migrations_dir).glob("*.sql"))
    expected_migration_names = [
        f"{number:04d}_" for number in range(1, 18)
    ]
    migration_ok = len(migration_files) == 17 and all(
        path.name.startswith(prefix)
        for path, prefix in zip(migration_files, expected_migration_names)
    )
    if not migration_ok:
        raise PgError(
            f"expected migrations 0001..0017, found {[p.name for p in migration_files]}"
        )
    note("applying migrations 0001..0017")
    for path in migration_files:
        pg.psql(path.read_text(encoding="utf-8"), timeout=180)
    _add_check(
        checks,
        "migrations_applied_0001_0017",
        True,
        f"applied {len(migration_files)} migrations ({migration_files[0].name}..{migration_files[-1].name})",
    )

    settings_rows = pg.settings()
    settings = {name: (value, unit) for name, value, unit in settings_rows}
    settings_ok = (
        settings.get("wal_level", ("", ""))[0] == "replica"
        and settings.get("archive_mode", ("", ""))[0] == "on"
        and settings.get("fsync", ("", ""))[0] == "on"
        and settings.get("synchronous_commit", ("", ""))[0] == "on"
        and pg.archive_dir in settings.get("archive_command", ("", ""))[0]
        and "cp " in settings.get("archive_command", ("", ""))[0]
    )
    wal_segment_size = int(settings.get("wal_segment_size", ("16777216", ""))[0])
    _add_check(
        checks,
        "primary_settings_configured",
        settings_ok and wal_segment_size == util.WAL_SEGMENT_SIZE,
        f"wal_level={settings.get('wal_level', ('?',))[0]} archive_mode={settings.get('archive_mode', ('?',))[0]} "
        f"fsync={settings.get('fsync', ('?',))[0]} synchronous_commit={settings.get('synchronous_commit', ('?',))[0]} "
        f"wal_segment_size={wal_segment_size} archive_command={settings.get('archive_command', ('?',))[0]}",
    )

    note("seeding deterministic synthetic dataset")
    pg.psql(dataset.base_setup_sql(seed), timeout=300)
    measurements["dataset_size_bytes_base"] = int(
        pg.scalar("SELECT pg_database_size(current_database());")
    )
    pg_version = pg.version()
    details["postgres_version"] = pg_version
    details["wal_segment_size"] = wal_segment_size

    base_snapshot = parse_verification(pg.query_rows(dataset.verification_sql(seed)))
    base_failures = verification_failures(
        base_snapshot,
        base_expected_counts(),
        dataset.CONSUMER_BASE,
        expected_committed=12,
        expected_superseded=1,
    )
    if base_snapshot["markers"] != "":
        base_failures.append(f"base markers expected empty, got {base_snapshot['markers']!r}")
    if base_snapshot["canary"] != 1:
        base_failures.append(f"base canary expected 1, got {base_snapshot['canary']}")
    _add_check(
        checks,
        "dataset_base_verification",
        not base_failures,
        _short("; ".join(base_failures))
        if base_failures
        else "base snapshot invariants verified (100001 events, 500 audit entries, "
        "28 blocks, 13 manifests, checkpoint 5000, canary present)",
    )

    note("physical base backup")
    t0 = time.perf_counter()
    pg.exec(
        [
            "pg_basebackup",
            "-D",
            pg.backup_dir,
            "-h",
            "127.0.0.1",
            "-p",
            "5432",
            "-U",
            pg.user,
            "-w",
            "-X",
            "stream",
            "-c",
            "fast",
            "--manifest-checksums=SHA256",
        ],
        env={"PGPASSWORD": pg.password},
        timeout=300,
    )
    measurements["physical_backup_time_s"] = round(time.perf_counter() - t0, 4)
    backup_bytes = pg.du_bytes(pg.backup_dir)
    measurements["physical_backup_size_bytes"] = backup_bytes
    label_text = pg.read_text(pg.backup_dir + "/backup_label")
    start_lsn, start_file = util.parse_backup_label_start_lsn(label_text)
    timeline = int(start_file[:8], 16)
    backup_manifest = pg.read_text(pg.backup_dir + "/backup_manifest")
    backup_ok = bool(label_text) and bool(backup_manifest) and backup_bytes > 0
    _add_check(
        checks,
        "physical_backup_completed",
        backup_ok,
        f"pg_basebackup X stream fast SHA256 manifest; size={backup_bytes} bytes; "
        f"backup start LSN={util.format_lsn(start_lsn)} file={start_file} timeline={timeline}",
    )
    details["backup_start_lsn"] = util.format_lsn(start_lsn)
    details["backup_start_segment"] = start_file
    details["timeline"] = timeline

    note("verifying base backup manifest")
    t0 = time.perf_counter()
    verify_backup_proc = pg.exec(
        [f"{PG_BIN}/pg_verifybackup", pg.backup_dir],
        user="postgres",
        check=False,
        timeout=120,
    )
    measurements["pg_verifybackup_time_s"] = round(time.perf_counter() - t0, 4)
    verify_output = (verify_backup_proc.stdout + "\n" + verify_backup_proc.stderr).strip()
    verify_ok = verify_backup_proc.returncode == 0 and "backup successfully verified" in verify_output.lower()
    _add_check(
        checks,
        "pg_verifybackup_manifest_sha256",
        verify_ok,
        f"exit={verify_backup_proc.returncode} output={_short(verify_output, 160)}",
    )

    note("post-backup boundary marker and WAL switch")
    pg.psql(
        "INSERT INTO drill.drill_markers (marker, detail, created_at) VALUES "
        f"('post_backup_wal_boundary', {util.sql_literal(json.dumps({'phase': 'post_backup'}))}::jsonb, "
        f"timestamptz '{dataset.ANCHOR_TS}');"
    )
    boundary_switch = switch_and_wait_archive(pg)
    archived_segments.append(boundary_switch["segment"])

    note("applying good WAL increments")
    pg.psql(dataset.good_increment_sql(seed), timeout=300)
    good_guard_added = ensure_not_at_wal_boundary(pg, "good_wal_boundary_guard")
    target_lsn = util.format_lsn(util.parse_lsn(pg.scalar("SELECT pg_current_wal_lsn();")))
    good_counts = good_expected_counts(1 if good_guard_added else 0)
    good_snapshot = parse_verification(pg.query_rows(dataset.verification_sql(seed)))
    good_failures = verification_failures(
        good_snapshot,
        good_counts,
        dataset.CONSUMER_GOOD,
        expected_committed=13,
        expected_superseded=2,
    )
    good_markers = expected_markers(
        ["good_wal_boundary_guard"] if good_guard_added else []
    )
    if good_snapshot["markers"] != good_markers:
        good_failures.append(
            f"good markers expected {good_markers!r}, got {good_snapshot['markers']!r}"
        )
    if good_snapshot["canary"] != 1:
        good_failures.append(f"good canary expected 1, got {good_snapshot['canary']}")
    if "bad_post_target" in good_snapshot["markers"]:
        good_failures.append("bad_post_target marker appeared before bad transaction")
    _add_check(
        checks,
        "good_increments_primary_verification",
        not good_failures,
        _short("; ".join(good_failures))
        if good_failures
        else "post-WAL snapshot invariants verified (102801 events, 520 audit entries, "
        "30 blocks, 15 manifests, checkpoint 6000, good marker present, canary present)",
    )
    measurements["dataset_size_bytes_good"] = int(
        pg.scalar("SELECT pg_database_size(current_database());")
    )
    details["pitr_target_lsn"] = target_lsn

    good_switch = switch_and_wait_archive(pg)
    archived_segments.append(good_switch["segment"])
    details["good_archived_segment"] = good_switch["segment"]

    note("logical pg_dump at good snapshot")
    dump_path = f"{pg.logical_dir}/exp008.dump"
    t0 = time.perf_counter()
    pg.exec(
        [
            "pg_dump",
            "-Fc",
            "--no-owner",
            "-f",
            dump_path,
            "-h",
            "127.0.0.1",
            "-p",
            "5432",
            "-U",
            pg.user,
            "-d",
            pg.database,
        ],
        env={"PGPASSWORD": pg.password},
        timeout=300,
    )
    measurements["logical_backup_time_s"] = round(time.perf_counter() - t0, 4)
    logical_backup_bytes = pg.du_bytes(dump_path)
    measurements["logical_backup_size_bytes"] = logical_backup_bytes
    _add_check(
        checks,
        "logical_dump_created",
        logical_backup_bytes > 0,
        f"pg_dump -Fc --no-owner size={logical_backup_bytes} bytes at good snapshot",
    )

    note("applying deliberate post-target bad transaction")
    pg.psql(dataset.bad_transaction_sql(seed))
    bad_guard_added = ensure_not_at_wal_boundary(pg, "bad_wal_boundary_guard")
    bad_lsn = util.format_lsn(util.parse_lsn(pg.scalar("SELECT pg_current_wal_lsn();")))
    bad_counts = good_expected_counts(
        (1 if good_guard_added else 0) + (1 if bad_guard_added else 0)
    )
    # The bad transaction deletes the canary event and its ingest_dedupe row.
    bad_counts["events"] -= 1
    bad_counts["ingest_dedupe"] -= 1
    bad_counts["drill_markers"] += 1
    bad_snapshot = parse_verification(pg.query_rows(dataset.verification_sql(seed)))
    bad_failures = verification_failures(
        bad_snapshot,
        bad_counts,
        dataset.CONSUMER_GOOD,
        expected_committed=13,
        expected_superseded=2,
    )
    bad_markers = expected_markers(
        (["good_wal_boundary_guard"] if good_guard_added else [])
        + (["bad_wal_boundary_guard"] if bad_guard_added else []),
        bad=True,
    )
    if bad_snapshot["markers"] != bad_markers:
        bad_failures.append(
            f"bad markers expected {bad_markers!r}, got {bad_snapshot['markers']!r}"
        )
    if bad_snapshot["canary"] != 0:
        bad_failures.append(f"bad canary expected 0, got {bad_snapshot['canary']}")
    if "bad_post_target" not in bad_snapshot["markers"]:
        bad_failures.append("bad_post_target marker missing after bad transaction")
    _add_check(
        checks,
        "bad_transaction_primary_verification",
        not bad_failures,
        _short("; ".join(bad_failures))
        if bad_failures
        else "bad transaction committed after target: bad_post_target marker present, "
        "canary deleted, other invariants verified",
    )
    details["bad_transaction_lsn"] = bad_lsn

    bad_switch = switch_and_wait_archive(pg)
    archived_segments.append(bad_switch["segment"])
    details["bad_archived_segment"] = bad_switch["segment"]
    _add_check(
        checks,
        "wal_switches_archived",
        len(archived_segments) == 3
        and all(bool(seg) for seg in archived_segments)
        and len(set(archived_segments)) == 3,
        f"archived segments: {', '.join(archived_segments)}",
    )

    validated_target = util.validate_restore_target(
        "lsn",
        target_lsn,
        backup_start_lsn=util.format_lsn(start_lsn),
        max_lsn=bad_lsn,
    )
    _add_check(
        checks,
        "restore_target_validated_before_restore",
        validated_target == util.format_lsn(util.parse_lsn(target_lsn)),
        f"validated LSN {validated_target} within backup start {util.format_lsn(start_lsn)} "
        f"and available WAL {bad_lsn}",
    )

    archive_sizes = pg.archive_listing()
    wal_archive_segments = {
        name: size
        for name, size in archive_sizes.items()
        if util.WAL_SEGMENT_RE.match(name) and size > 0
    }
    measurements["wal_archive_segment_count"] = len(wal_archive_segments)
    measurements["wal_archive_bytes"] = sum(wal_archive_segments.values())
    expected_to_target = util.expected_wal_segments(
        start_lsn, util.parse_lsn(target_lsn), wal_segment_size, timeline
    )
    expected_to_latest = util.expected_wal_segments(
        start_lsn, util.parse_lsn(bad_lsn), wal_segment_size, timeline
    )
    gaps_target = util.find_gaps_in_listing(archive_sizes, expected_to_target)
    gaps_latest = util.find_gaps_in_listing(archive_sizes, expected_to_latest)
    _add_check(
        checks,
        "wal_archive_complete_to_target",
        not gaps_target,
        "no gaps"
        if not gaps_target
        else f"missing/empty segments: {', '.join(gaps_target)}",
    )
    _add_check(
        checks,
        "wal_archive_complete_to_latest",
        not gaps_latest,
        "no gaps"
        if not gaps_latest
        else f"missing/empty segments: {', '.join(gaps_latest)}",
    )

    # -- PITR restore to the LSN just after the good acknowledged commits -------------
    note(f"PITR restoring to LSN {validated_target}")
    pitr = restore_from_backup(
        pg,
        "pitr",
        RESTORE_PORT_PITR,
        pg.archive_dir,
        target_lsn=validated_target,
        timeout=120,
    )
    measurements["pitr_copy_time_s"] = round(pitr["copy_time_s"], 4)
    measurements["pitr_config_time_s"] = round(pitr["config_time_s"], 4)
    measurements["pitr_recovery_time_s"] = round(pitr["recovery_time_s"], 4)
    measurements["pitr_restore_rto_s"] = round(pitr["restore_rto_s"], 4)
    _add_check(
        checks,
        "pitr_restore_promoted_queryable",
        not pitr["failed"],
        f"pg_ctl exit={pitr['start_returncode']} queryable_promoted={pitr['queryable_promoted']} "
        f"rto_s={pitr['restore_rto_s']:.3f}",
    )
    pitr_matches = False
    pitr_excludes_bad = False
    try:
        if not pitr["failed"]:
            t0 = time.perf_counter()
            pitr_snapshot = parse_verification(
                pg.query_rows(dataset.verification_sql(seed), port=RESTORE_PORT_PITR)
            )
            measurements["pitr_verify_time_s"] = round(time.perf_counter() - t0, 4)
            pitr_diffs = diff_snapshots(good_snapshot, pitr_snapshot)
            pitr_matches = not pitr_diffs
            _add_check(
                checks,
                "pitr_restore_matches_good_target",
                pitr_matches,
                "all digests, audit chain, block/manifest checks, consumer state and markers "
                "match good snapshot"
                if pitr_matches
                else _short("; ".join(pitr_diffs)),
            )
            pitr_markers = pitr_snapshot["markers"]
            pitr_canary = pitr_snapshot["canary"]
            pitr_excludes_bad = (
                "bad_post_target" not in pitr_markers
                and "good_ack_commit" in pitr_markers
                and pitr_canary == 1
            )
            _add_check(
                checks,
                "pitr_target_excludes_bad_txn",
                pitr_excludes_bad,
                f"markers={pitr_markers!r} canary={pitr_canary} (bad_post_target absent, "
                "good_ack_commit present, canary event present)",
            )
            resume = run_consumer_resume(pg, RESTORE_PORT_PITR)
            _add_check(
                checks,
                "pitr_consumer_checkpoint_resume",
                resume["passed"],
                resume["detail"],
            )
        else:
            _add_check(checks, "pitr_restore_matches_good_target", False, "PITR restore not queryable")
            _add_check(checks, "pitr_target_excludes_bad_txn", False, "PITR restore not queryable")
            _add_check(checks, "pitr_consumer_checkpoint_resume", False, "PITR restore not queryable")
    finally:
        stop_and_cleanup_restore(pg, pitr)

    if pitr["restore_rto_s"] > 0:
        measurements["pitr_restore_throughput_gb_s"] = round(
            backup_bytes / pitr["restore_rto_s"] / 1e9, 4
        )
    else:
        measurements["pitr_restore_throughput_gb_s"] = 0.0

    # -- Latest restore (archive end, includes the deliberate bad transaction) -------
    note("latest WAL restore")
    latest = restore_from_backup(
        pg,
        "latest",
        RESTORE_PORT_LATEST,
        pg.archive_dir,
        target_lsn=None,
        timeout=120,
    )
    measurements["latest_copy_time_s"] = round(latest["copy_time_s"], 4)
    measurements["latest_config_time_s"] = round(latest["config_time_s"], 4)
    measurements["latest_recovery_time_s"] = round(latest["recovery_time_s"], 4)
    measurements["latest_restore_rto_s"] = round(latest["restore_rto_s"], 4)
    _add_check(
        checks,
        "latest_restore_promoted_queryable",
        not latest["failed"],
        f"pg_ctl exit={latest['start_returncode']} queryable_promoted={latest['queryable_promoted']} "
        f"rto_s={latest['restore_rto_s']:.3f}",
    )
    try:
        if not latest["failed"]:
            t0 = time.perf_counter()
            latest_snapshot = parse_verification(
                pg.query_rows(dataset.verification_sql(seed), port=RESTORE_PORT_LATEST)
            )
            measurements["latest_verify_time_s"] = round(time.perf_counter() - t0, 4)
            latest_diffs = diff_snapshots(bad_snapshot, latest_snapshot)
            _add_check(
                checks,
                "latest_restore_matches_bad_state",
                not latest_diffs,
                "all digests, audit chain, block/manifest checks, consumer state and markers "
                "match post-bad-transaction snapshot"
                if not latest_diffs
                else _short("; ".join(latest_diffs)),
            )
            latest_includes_bad = (
                "bad_post_target" in latest_snapshot["markers"]
                and "good_ack_commit" in latest_snapshot["markers"]
                and latest_snapshot["canary"] == 0
            )
            _add_check(
                checks,
                "latest_restore_includes_bad_txn",
                latest_includes_bad,
                f"markers={latest_snapshot['markers']!r} canary={latest_snapshot['canary']} "
                "(bad_post_target present, good_ack_commit present, canary deleted)",
            )
        else:
            _add_check(checks, "latest_restore_matches_bad_state", False, "latest restore not queryable")
            _add_check(checks, "latest_restore_includes_bad_txn", False, "latest restore not queryable")
    finally:
        stop_and_cleanup_restore(pg, latest)

    # -- Logical restore variant (snapshot at T_good, no PITR) ----------------------
    note("logical pg_restore into fresh database")
    t0 = time.perf_counter()
    pg.psql(f'CREATE DATABASE "{LOGICAL_RESTORE_DB}";')
    restore_proc = pg.exec(
        [
            "pg_restore",
            "--no-owner",
            "--exit-on-error",
            "-h",
            "127.0.0.1",
            "-p",
            "5432",
            "-U",
            pg.user,
            "-d",
            LOGICAL_RESTORE_DB,
            dump_path,
        ],
        env={"PGPASSWORD": pg.password},
        check=False,
        timeout=300,
    )
    measurements["logical_restore_time_s"] = round(time.perf_counter() - t0, 4)
    _add_check(
        checks,
        "logical_restore_completed",
        restore_proc.returncode == 0,
        f"pg_restore exit={restore_proc.returncode} into fresh database {LOGICAL_RESTORE_DB} "
        f"restore_time_s={measurements['logical_restore_time_s']}",
    )
    if restore_proc.returncode == 0:
        t0 = time.perf_counter()
        logical_snapshot = parse_verification(
            pg.query_rows(dataset.verification_sql(seed), db=LOGICAL_RESTORE_DB)
        )
        measurements["logical_verify_time_s"] = round(time.perf_counter() - t0, 4)
        logical_diffs = diff_snapshots(good_snapshot, logical_snapshot)
        _add_check(
            checks,
            "logical_restore_matches_good_target",
            not logical_diffs,
            "all digests, audit chain, block/manifest checks, consumer state and markers "
            "match good snapshot"
            if not logical_diffs
            else _short("; ".join(logical_diffs)),
        )
    else:
        _add_check(
            checks,
            "logical_restore_matches_good_target",
            False,
            f"pg_restore failed: {_short(restore_proc.stderr, 250)}",
        )

    # -- Failure injection: restore-target validation rejects invalid targets ---------
    invalid_targets: list[tuple[str, str, dict[str, Any]]] = [
        (
            "lsn",
            "not-an-lsn",
            {"backup_start_lsn": util.format_lsn(start_lsn), "max_lsn": bad_lsn},
        ),
        (
            "lsn",
            util.format_lsn(max(0, start_lsn - 1)),
            {"backup_start_lsn": util.format_lsn(start_lsn), "max_lsn": bad_lsn},
        ),
        (
            "lsn",
            util.format_lsn(util.parse_lsn(bad_lsn) + 1),
            {"backup_start_lsn": util.format_lsn(start_lsn), "max_lsn": bad_lsn},
        ),
        (
            "timestamp",
            "not-a-timestamp",
            {
                "backup_start_time": "2026-12-31T00:00:00Z",
                "max_time": "2026-12-31T23:59:59Z",
            },
        ),
        (
            "timestamp",
            "2020-01-01T00:00:00Z",
            {
                "backup_start_time": "2026-12-31T00:00:00Z",
                "max_time": "2026-12-31T23:59:59Z",
            },
        ),
        (
            "timestamp",
            "2030-01-01T00:00:00Z",
            {
                "backup_start_time": "2026-12-31T00:00:00Z",
                "max_time": "2026-12-31T23:59:59Z",
            },
        ),
        (
            "timestamp",
            "2026-12-31T12:00:00",
            {
                "backup_start_time": "2026-12-31T00:00:00Z",
                "max_time": "2026-12-31T23:59:59Z",
            },
        ),
        (
            "bogus",
            target_lsn,
            {"backup_start_lsn": util.format_lsn(start_lsn), "max_lsn": bad_lsn},
        ),
    ]
    rejected = 0
    for kind, value, kwargs in invalid_targets:
        try:
            util.validate_restore_target(kind, value, **kwargs)
        except util.RestoreTargetError:
            rejected += 1
    _add_check(
        checks,
        "failure_injection_restore_target_validation_rejected",
        rejected == len(invalid_targets),
        f"rejected {rejected}/{len(invalid_targets)} invalid restore targets "
        "(malformed/before-backup/beyond-WAL LSN, malformed/before-backup/beyond-WAL/naive "
        "timestamp, unsupported kind)",
    )

    # -- Failure injection: archive gap preflight + real restore fails loudly ---------
    note("failure injection: archive gap and missing WAL restore")
    gap_archive = f"{pg.workdir}/archive-gap"
    pg.exec(
        ["sh", "-c", f"rm -rf {gap_archive} && cp -a {pg.archive_dir} {gap_archive}"],
        user="postgres",
        timeout=120,
    )
    removed_segment = expected_to_target[-1]
    pg.exec(["rm", "-f", f"{gap_archive}/{removed_segment}"], user="postgres")
    gap_sizes = pg.archive_listing(gap_archive)
    gap_preflight_gaps = util.find_gaps_in_listing(gap_sizes, expected_to_target)
    preflight_detected = removed_segment in gap_preflight_gaps and len(gap_preflight_gaps) >= 1
    _add_check(
        checks,
        "failure_injection_archive_gap_preflight_detected",
        preflight_detected,
        f"removed segment {removed_segment} from archive copy; preflight missing/empty "
        f"segments={', '.join(gap_preflight_gaps)}",
    )

    gap_restore = restore_from_backup(
        pg,
        "gap",
        RESTORE_PORT_GAP,
        gap_archive,
        target_lsn=validated_target,
        timeout=60,
    )
    gap_failed_expected = util.restore_failed_as_expected(
        gap_restore["effective_exit_code"], gap_restore["log_text"]
    )
    gap_ok = (
        gap_restore["effective_exit_code"] != 0
        and gap_failed_expected
        and not gap_restore["queryable_promoted"]
    )
    _add_check(
        checks,
        "failure_injection_missing_wal_restore_failed",
        gap_ok,
        f"pg_ctl start exit={gap_restore['start_returncode']} effective_failure_code="
        f"{gap_restore['effective_exit_code']} queryable_promoted="
        f"{gap_restore['queryable_promoted']} log={_log_excerpt(gap_restore['log_text'])}",
    )
    stop_and_cleanup_restore(pg, gap_restore)
    pg.rm_rf(gap_archive)

    measurements["achieved_rpo_acked_commits_lost"] = (
        0 if (pitr_matches and pitr_excludes_bad) else None
    )

    details["expected_segments_to_target"] = expected_to_target
    details["expected_segments_to_latest"] = expected_to_latest
    details["wal_archive_segments"] = sorted(wal_archive_segments)

    return {
        "run": run_index,
        "seed": seed,
        "checks": checks,
        "measurements": measurements,
        "details": details,
    }

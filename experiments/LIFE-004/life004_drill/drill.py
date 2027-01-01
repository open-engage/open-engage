"""LIFE-004 restore drill harness (full physical PITR + logical, and logical-only CI subset)."""

from __future__ import annotations

import hashlib
import json
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from . import util
from .pg import (
    DockerPg,
    ExternalPg,
    PgError,
    PG_BIN,
    RESTORE_PORT_GAP,
    RESTORE_PORT_LATEST,
    RESTORE_PORT_PITR,
)

EXPECTED_HEAD_VERSION = 24
CANARY_MESSAGE_ID = "life004-msg-unsealed-4"
GOOD_MESSAGE_PREFIX = "life004-msg-good-"
BAD_MESSAGE_ID = "life004-msg-bad-marker"
BAD_OUTBOX_DEDUPE = "life004-outbox-bad-marker"
CHECKPOINT_STREAM = "life004.projection"
SNAPSHOT_TABLES = [
    "analytics.user_daily_features",
    "app.audit_log",
    "delivery.send_ledger",
    "events.block_manifest",
    "events.compaction_windows",
    "events.event_blocks",
    "events.events",
    "events.ingest_dedupe",
    "identity.key_destruction_ledger",
    "identity.pii_vault",
    "identity.profiles",
    "ops.checkpoints",
    "ops.compaction_jobs",
    "ops.outbox",
    "ops.stream_events",
    "ops.tasks",
]
EXPECTED_TABLE_ROWS = {
    "analytics.user_daily_features": 10,
    "app.audit_log": 10,
    "delivery.send_ledger": 21,
    "events.block_manifest": 3,
    "events.compaction_windows": 2,
    "events.event_blocks": 10,
    "events.events": 27,
    "events.ingest_dedupe": 27,
    "identity.key_destruction_ledger": 1,
    "identity.pii_vault": 20,
    "identity.profiles": 20,
    "ops.checkpoints": 1,
    "ops.compaction_jobs": 2,
    "ops.outbox": 7,
    "ops.stream_events": 6,
}


def utc_now() -> str:
    import datetime as dt

    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def deterministic_uuid(label: str) -> str:
    digest = bytearray(hashlib.sha256(f"life004:{label}".encode("utf-8")).digest()[:16])
    digest[6] = (digest[6] & 0x0F) | 0x40
    digest[8] = (digest[8] & 0x3F) | 0x80
    return str(uuid.UUID(bytes=bytes(digest)))


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sql_lit(value: str) -> str:
    return util.sql_literal(value)


def good_increment_sql() -> str:
    """Accepted writes after the physical backup: 12 events, 2 outbox, 1 ledger, 1 stream event."""
    lines = ["BEGIN;"]
    for index in range(12):
        event_id = deterministic_uuid(f"good-event-{index}")
        message_id = f"{GOOD_MESSAGE_PREFIX}{index}"
        user_id = f"user-{(index % 20) + 1:06d}"
        props = json.dumps({"source": "life004", "good": index}, sort_keys=True)
        lines.append(
            "WITH ts AS (SELECT now() + interval '2 hours' + make_interval(secs => "
            f"{index}) AS occurred_at)\n"
            "INSERT INTO events.events (occurred_at, event_id, user_id, type, received_at, "
            "properties, message_id, source, ingest_seq)\n"
            f"SELECT occurred_at, '{event_id}'::uuid, '{user_id}', 'page_view', occurred_at, "
            f"{sql_lit(props)}::jsonb, '{message_id}', 'http', {100 + index} FROM ts;"
        )
        lines.append(
            "WITH ts AS (SELECT now() + interval '2 hours' + make_interval(secs => "
            f"{index}) AS occurred_at)\n"
            "INSERT INTO events.ingest_dedupe (event_id, message_id, received_at, expires_at)\n"
            f"SELECT '{event_id}'::uuid, '{message_id}', occurred_at, "
            "occurred_at + interval '24 hours' FROM ts;"
        )
    for index in (1, 2):
        payload = json.dumps({"good": index}, sort_keys=True)
        lines.append(
            "INSERT INTO ops.outbox (topic, payload, dedupe_key, created_at, available_at, "
            "status, attempts) VALUES ('life004.event', "
            f"{sql_lit(payload)}::jsonb, 'life004-outbox-good-{index}', now(), now(), "
            "'pending', 0);"
        )
    ledger_message = sha256_hex("life004-ledger-good-1")
    lines.append(
        "INSERT INTO delivery.send_ledger (message_id, user_id, channel, origin, "
        "idempotency_key, provider, status, attempts, metadata, created_at, updated_at) "
        f"VALUES ('{ledger_message}', 'user-000001', 'email', 'api', 'life004-idem-good-1', "
        "'ses', 'queued', 0, '{\"life004\": \"good\"}'::jsonb, now(), now());"
    )
    lines.append(
        "INSERT INTO ops.stream_events (stream, event_key, payload, producer_xid, created_at) "
        f"VALUES ('{CHECKPOINT_STREAM}', 'evt-good-1', '{{\"good\": 1}}'::jsonb, 1006, now());"
    )
    lines.append(
        "UPDATE ops.checkpoints SET generation = generation + 1, "
        "metadata = '{\"life004\": \"good\"}'::jsonb, updated_at = now() "
        f"WHERE stream = '{CHECKPOINT_STREAM}';"
    )
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def wal_guard_sql(label: str) -> str:
    payload = json.dumps({"guard": label})
    return (
        "INSERT INTO ops.tasks (kind, payload, dedupe_key, due_at, status, attempts, "
        "max_attempts, created_at, updated_at) VALUES ('life004.wal_guard', "
        f"{sql_lit(payload)}::jsonb, 'life004-task-wal-guard-{label}', now(), 'pending', "
        "0, 8, now(), now()) ON CONFLICT (kind, dedupe_key) DO NOTHING;\n"
    )


def bad_transaction_sql() -> str:
    """Deliberate post-target transaction: delete canary, add bad marker rows."""
    bad_event_id = deterministic_uuid("bad-event")
    return f"""
BEGIN;
DELETE FROM events.ingest_dedupe WHERE message_id = '{CANARY_MESSAGE_ID}';
DELETE FROM events.events WHERE message_id = '{CANARY_MESSAGE_ID}';
INSERT INTO ops.outbox (topic, payload, dedupe_key, created_at, available_at, status, attempts)
VALUES ('life004.event', '{{"bad": true}}'::jsonb, '{BAD_OUTBOX_DEDUPE}', now(), now(), 'pending', 0);
INSERT INTO events.events (occurred_at, event_id, user_id, type, received_at, properties,
    message_id, source, ingest_seq)
VALUES (now() + interval '3 hours', '{bad_event_id}'::uuid, 'user-000001', 'page_view', now(),
    '{{"source": "life004", "bad": true}}'::jsonb, '{BAD_MESSAGE_ID}', 'http', 9001);
INSERT INTO events.ingest_dedupe (event_id, message_id, received_at, expires_at)
VALUES ('{bad_event_id}'::uuid, '{BAD_MESSAGE_ID}', now(), now() + interval '24 hours');
COMMIT;
"""


FAULT_MANIFEST_SQL = (
    "UPDATE events.block_manifest SET visible_blocks = "
    "array_remove(visible_blocks, visible_blocks[1]) "
    "WHERE scope = 'dataset' AND epoch = "
    "(SELECT max(epoch) FROM events.block_manifest WHERE scope = 'dataset');"
)
FAULT_LEDGER_SQL = "DELETE FROM delivery.send_ledger WHERE idempotency_key = 'life004-idem-seed-1';"
FAULT_BLOCK_SQL = (
    "UPDATE events.event_blocks SET data = set_byte(data, 0, 255 - get_byte(data, 0)) "
    "WHERE block_id = (SELECT visible_blocks[1] FROM events.block_manifest "
    "WHERE scope = 'dataset' ORDER BY epoch DESC LIMIT 1);"
)

GOOD_STATE_PROBE_SQL = f"""
SELECT
  (SELECT count(*) FROM events.events WHERE message_id = '{CANARY_MESSAGE_ID}'),
  (SELECT count(*) FROM events.events WHERE message_id LIKE '{GOOD_MESSAGE_PREFIX}%'),
  (SELECT count(*) FROM events.events WHERE message_id = '{BAD_MESSAGE_ID}'),
  (SELECT count(*) FROM ops.outbox WHERE dedupe_key = '{BAD_OUTBOX_DEDUPE}'),
  (SELECT count(*) FROM ops.outbox WHERE dedupe_key LIKE 'life004-outbox-good-%'),
  (SELECT count(*) FROM delivery.send_ledger WHERE idempotency_key = 'life004-idem-good-1'),
  (SELECT count(*) FROM ops.stream_events WHERE stream = '{CHECKPOINT_STREAM}' AND event_key = 'evt-good-1');
"""
BAD_STATE_PROBE_SQL = GOOD_STATE_PROBE_SQL.replace(
    "message_id = 'life004-msg-unsealed-4'", "message_id = 'life004-msg-unsealed-4'"
)
GOOD_PROBE_EXPECTED = [1, 12, 0, 0, 2, 1, 1]
BAD_PROBE_EXPECTED = [0, 12, 1, 1, 2, 1, 1]


def _short(value: object, limit: int = 400) -> str:
    text = " ".join(str(value).split())
    return text if len(text) <= limit else text[: limit - 3] + "..."


def add_check(checks: list[dict], name: str, passed: bool, detail: str = "") -> bool:
    checks.append({"name": name, "passed": bool(passed), "detail": _short(detail, 600)})
    return bool(passed)


def save_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


class DrillBinary:
    def __init__(self, binary: Path, command_log: list[str]) -> None:
        self.binary = Path(binary)
        self.command_log = command_log
        self.last_stderr = ""

    def run(self, args: list[str], *, timeout: int = 300) -> tuple[subprocess.CompletedProcess[str], Any]:
        command = [str(self.binary), *args]
        self.command_log.append(" ".join(command))
        try:
            proc = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            raise PgError(f"life004-drill timed out after {timeout}s: {' '.join(command)}") from exc
        self.last_stderr = proc.stderr
        report: Any = None
        if proc.stdout.strip():
            try:
                report = json.loads(proc.stdout)
            except json.JSONDecodeError:
                report = None
        return proc, report


def invoke_snapshot(
    binary: DrillBinary, url: str, out_path: Path, timeout: int = 180
) -> tuple[subprocess.CompletedProcess[str], Any, float]:
    t0 = time.perf_counter()
    proc, report = binary.run(
        ["snapshot", "--url", url, "--out", str(out_path)], timeout=timeout
    )
    return proc, report, time.perf_counter() - t0


def invoke_verify(
    binary: DrillBinary,
    url: str,
    expected_path: Path,
    out_path: Path,
    timeout: int = 300,
) -> tuple[subprocess.CompletedProcess[str], Any, float]:
    t0 = time.perf_counter()
    proc, report = binary.run(
        ["verify", "--url", url, "--expected", str(expected_path), "--out", str(out_path)],
        timeout=timeout,
    )
    return proc, report, time.perf_counter() - t0


def invoke_resume(
    binary: DrillBinary,
    url: str,
    expected_path: Path,
    out_path: Path,
    timeout: int = 300,
) -> tuple[subprocess.CompletedProcess[str], Any, float]:
    t0 = time.perf_counter()
    proc, report = binary.run(
        ["resume", "--url", url, "--expected", str(expected_path), "--out", str(out_path)],
        timeout=timeout,
    )
    return proc, report, time.perf_counter() - t0


def integrity_all_clear(snapshot: Any) -> bool:
    return bool(
        isinstance(snapshot, dict)
        and isinstance(snapshot.get("integrity"), dict)
        and snapshot["integrity"].get("all_clear") is True
    )


def probe_rows(ops: Any, db: str, sql: str, *, port: int | None = None) -> list[int]:
    if port is not None:
        rows = ops.pg.query_rows(sql, db=db, port=port)
    else:
        rows = ops.query_rows(sql, db=db)
    if not rows:
        return []
    return [int(value) for value in rows[0]]


def probe_matches(actual: list[int], expected: list[int]) -> bool:
    return actual == expected


def verify_snapshot_invariants(snapshot: Any, expected_reader_count: int = 27) -> tuple[bool, str]:
    failures: list[str] = []

    def check(condition: bool, message: str) -> None:
        if not condition:
            failures.append(message)

    if not isinstance(snapshot, dict):
        return False, "snapshot missing"
    schema = snapshot.get("schema", {})
    check(schema.get("schema_ok") is True, f"schema_ok={schema.get('schema_ok')}")
    check(schema.get("ready") is True, f"schema ready={schema.get('ready')}")
    check(
        schema.get("current_version") == EXPECTED_HEAD_VERSION
        and schema.get("head_version") == EXPECTED_HEAD_VERSION
        and schema.get("expected_head") == EXPECTED_HEAD_VERSION,
        f"schema versions current={schema.get('current_version')} "
        f"head={schema.get('head_version')} expected={schema.get('expected_head')}",
    )
    integrity = snapshot.get("integrity", {})
    check(integrity.get("all_clear") is True, f"integrity all_clear={integrity.get('all_clear')}")
    integrity_checks = integrity.get("checks", {})
    for name in (
        "schema",
        "blocks",
        "manifests",
        "visible",
        "reader",
        "consumers",
        "identity",
        "compaction",
        "audit",
    ):
        check(integrity_checks.get(name) is True, f"integrity check {name} is false")
    if integrity.get("failures"):
        failures.append("integrity failures: " + "; ".join(str(f) for f in integrity["failures"]))

    summary = snapshot.get("blocks", {}).get("summary", {})
    check(summary.get("count") == 10, f"block count={summary.get('count')}")
    check(
        summary.get("by_state") == {"building": 1, "deleted": 1, "ready": 6, "retiring": 2},
        f"block states={summary.get('by_state')}",
    )
    for key in (
        "bytes_mismatches",
        "checksum_mismatches",
        "decode_failures",
        "row_count_mismatches",
        "superseded_target_missing",
        "ready_with_superseded",
        "visible_decode_failures",
    ):
        check(summary.get(key) == 0, f"blocks.{key}={summary.get(key)}")
    for item in snapshot.get("blocks", {}).get("items", []):
        block_id = item.get("block_id")
        for key in ("bytes_match", "checksum_match", "decode_ok", "row_count_match"):
            check(item.get(key) is True, f"block {block_id} {key}={item.get(key)}")

    manifests = snapshot.get("manifests", {})
    check(manifests.get("consistent") is True, "manifests consistent is false")
    check(manifests.get("epochs_contiguous") is True, "manifest epochs not contiguous")
    check(manifests.get("dangling_refs") == 0, f"manifest dangling={manifests.get('dangling_refs')}")
    check(
        manifests.get("cutoff_violations") == 0,
        f"manifest cutoff_violations={manifests.get('cutoff_violations')}",
    )
    check(
        manifests.get("latest_non_ready_refs") == 0,
        f"manifest latest_non_ready_refs={manifests.get('latest_non_ready_refs')}",
    )
    check(
        manifests.get("unvisible_ready_blocks") == 0,
        f"manifest unvisible_ready={manifests.get('unvisible_ready_blocks')}",
    )
    check(manifests.get("latest_epoch") == 3, f"manifest latest_epoch={manifests.get('latest_epoch')}")
    check(
        manifests.get("latest_visible_blocks") == 6,
        f"manifest visible blocks={manifests.get('latest_visible_blocks')}",
    )
    check(len(manifests.get("items", [])) == 3, f"manifest item count={len(manifests.get('items', []))}")

    visible = snapshot.get("visible", {})
    check(visible.get("rows") == expected_reader_count, f"visible rows={visible.get('rows')}")
    check(
        visible.get("distinct") == expected_reader_count,
        f"visible distinct={visible.get('distinct')}",
    )
    check(visible.get("overlap") == 0, f"visible overlap={visible.get('overlap')}")
    check(
        visible.get("decode_failures") == 0,
        f"visible decode_failures={visible.get('decode_failures')}",
    )
    check(
        visible.get("rows_match_expected_blocks") is True,
        f"visible rows_match_expected_blocks={visible.get('rows_match_expected_blocks')}",
    )
    check(bool(visible.get("logical_checksum")), "visible logical_checksum missing")

    reader = snapshot.get("reader", {})
    trace = reader.get("trace", {})
    estimate = reader.get("count_estimate", {})
    check(reader.get("ok") is True, f"reader ok={reader.get('ok')} error={reader.get('error')}")
    check(reader.get("unique_matches") is True, f"reader unique_matches={reader.get('unique_matches')}")
    check(
        reader.get("no_limit_applied") is True, f"reader limit_applied={trace.get('limit_applied')}"
    )
    check(reader.get("count") == expected_reader_count, f"reader count={reader.get('count')}")
    check(
        reader.get("unique_count") == expected_reader_count,
        f"reader unique_count={reader.get('unique_count')}",
    )
    check(reader.get("count_estimate_ok") is True, "reader count_estimate_ok false")
    check(reader.get("count_estimate_matches") is True, "reader count_estimate_matches false")
    check(estimate.get("exact") is True and estimate.get("capped") is False, f"estimate={estimate}")
    check(
        estimate.get("estimated_rows") == expected_reader_count,
        f"estimated_rows={estimate.get('estimated_rows')}",
    )
    check(trace.get("manifest_epoch") == 3, f"reader trace manifest_epoch={trace.get('manifest_epoch')}")
    check(trace.get("visible_blocks") == 6, f"reader visible_blocks={trace.get('visible_blocks')}")
    check(trace.get("log_only") is False, f"reader log_only={trace.get('log_only')}")
    check(
        trace.get("duplicates_deduped") == 5,
        f"reader duplicates_deduped={trace.get('duplicates_deduped')}",
    )
    check(
        trace.get("results_returned") == expected_reader_count,
        f"reader results_returned={trace.get('results_returned')}",
    )

    consumers = snapshot.get("consumers", {})
    outbox = consumers.get("outbox", {})
    check(outbox.get("lease_violations") == 0, f"outbox lease_violations={outbox.get('lease_violations')}")
    check(outbox.get("total") == 7, f"outbox total={outbox.get('total')}")
    check(
        outbox.get("by_status") == {"pending": 6, "processed": 1},
        f"outbox by_status={outbox.get('by_status')}",
    )
    tasks = consumers.get("tasks", {})
    check(tasks.get("lease_violations") == 0, f"tasks lease_violations={tasks.get('lease_violations')}")
    check(tasks.get("total") in (3, 4), f"tasks total={tasks.get('total')}")
    ledger = consumers.get("ledger", {})
    check(ledger.get("sending_without_lease") == 0, "ledger sending_without_lease != 0")
    check(ledger.get("duplicate_idempotency_keys") == 0, "ledger duplicate idempotency keys != 0")
    check(ledger.get("total") == 21, f"ledger total={ledger.get('total')}")
    checkpoints = consumers.get("checkpoints", {})
    checkpoint_items = checkpoints.get("items", [])
    check(checkpoints.get("count") == 1 and len(checkpoint_items) == 1, f"checkpoints={checkpoints}")
    if checkpoint_items:
        item = checkpoint_items[0]
        check(item.get("stream") == CHECKPOINT_STREAM, f"checkpoint stream={item.get('stream')}")
        check(item.get("generation") == 4, f"checkpoint generation={item.get('generation')}")
        check(
            item.get("metadata") == {"life004": "good"},
            f"checkpoint metadata={item.get('metadata')}",
        )
        check(item.get("horizon_xmin") == 0, f"checkpoint horizon={item.get('horizon_xmin')}")

    identity = snapshot.get("identity", {})
    check(identity.get("profiles") == 20, f"identity profiles={identity.get('profiles')}")
    check(identity.get("vault_rows") == 20, f"identity vault_rows={identity.get('vault_rows')}")
    check(identity.get("kdl_rows") == 1, f"identity kdl_rows={identity.get('kdl_rows')}")
    for key, value in (identity.get("violations") or {}).items():
        check(value == 0, f"identity violations.{key}={value}")

    compaction = snapshot.get("compaction", {})
    check(compaction.get("building_blocks") == 1, f"building_blocks={compaction.get('building_blocks')}")
    check(
        compaction.get("orphan_building_stale") == 0,
        f"orphan_building_stale={compaction.get('orphan_building_stale')}",
    )
    check(
        compaction.get("unretired_below_latest_cutoff") == 0,
        f"unretired_below_latest_cutoff={compaction.get('unretired_below_latest_cutoff')}",
    )
    jobs = compaction.get("jobs", {})
    check(
        jobs.get("active_lease_violations") == 0,
        f"compaction active_lease_violations={jobs.get('active_lease_violations')}",
    )

    audit = snapshot.get("audit", {})
    check(audit.get("valid") is True, f"audit valid={audit.get('valid')}")
    check(audit.get("entries") == 10, f"audit entries={audit.get('entries')}")
    check(audit.get("chain_contiguous") is True, "audit chain not contiguous")
    check(audit.get("genesis_ok") is True, "audit genesis invalid")
    check(audit.get("hash_mismatches") == 0, f"audit hash_mismatches={audit.get('hash_mismatches')}")
    check(audit.get("link_mismatches") == 0, f"audit link_mismatches={audit.get('link_mismatches')}")

    tables = snapshot.get("tables", {})
    check(set(tables.keys()) == set(SNAPSHOT_TABLES), f"snapshot tables keys={sorted(tables.keys())}")
    for table in SNAPSHOT_TABLES:
        table_info = tables.get(table, {})
        check(isinstance(table_info.get("digest"), str) and len(table_info["digest"]) == 64, f"{table} digest missing")
        if table in EXPECTED_TABLE_ROWS:
            check(
                table_info.get("rows") == EXPECTED_TABLE_ROWS[table],
                f"{table} rows={table_info.get('rows')} expected={EXPECTED_TABLE_ROWS[table]}",
            )
        elif table == "ops.tasks":
            check(table_info.get("rows") in (3, 4), f"ops.tasks rows={table_info.get('rows')}")

    if failures:
        return False, "; ".join(failures[:8])
    return (
        True,
        "schema head 24, 10 blocks valid (6 ready/2 retiring/1 deleted/1 building), "
        "3 manifests consistent (latest epoch 3 visible 6), tables digests match, "
        f"STO-004 reader {expected_reader_count} unique rows in 6 blocks + log, "
        "consumer/identity/compaction/audit invariants clear",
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
    dest = f"{pg.restore_dir}/{name}"
    log_path = f"{pg.restore_dir}/{name}.log"
    t0 = time.perf_counter()
    pg.exec(
        [
            "sh",
            "-c",
            f"rm -rf {dest} && mkdir -p {pg.restore_dir} && cp -a {pg.backup_dir} {dest}",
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
            f"-p {port} -c listen_addresses=0.0.0.0",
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


def log_excerpt(log_text: str) -> str:
    noise = (
        "the database system is not accepting connections",
        "cp: cannot stat",
        ".history",
    )
    lines = [
        line
        for line in (log_text or "").splitlines()
        if line.strip() and not any(item in line.lower() for item in noise)
    ]
    signals = (
        "fatal",
        "no such file",
        "could not",
        "recovery ended before",
        "does not exist",
    )
    selected = [line for line in lines if any(signal in line.lower() for signal in signals)]
    return _short(" | ".join(selected[-3:] if selected else lines[-3:]), 300)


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


def ensure_not_at_wal_boundary(pg: DockerPg, label: str) -> bool:
    """Insert a guard task if the WAL insert point is exactly on a segment boundary."""
    lsn = pg.scalar("SELECT pg_current_wal_lsn();")
    if util.parse_lsn(lsn) % util.WAL_SEGMENT_SIZE != 0:
        return False
    pg.psql(wal_guard_sql(label))
    return True


class FullOps:
    """SQL/dump operations inside the disposable full-drill container."""

    def __init__(self, pg: DockerPg, host: str = "127.0.0.1") -> None:
        self.pg = pg
        self.host = host

    def url(self, db: str, *, host_port: int | None = None) -> str:
        port = self.pg.port if host_port is None else host_port
        return (
            f"postgres://{self.pg.user}:{self.pg.password}@{self.host}:{port}/{db}"
            "?sslmode=disable"
        )

    def psql(
        self, sql: str, *, db: str | None = None, check: bool = True, timeout: int = 300
    ) -> subprocess.CompletedProcess[str]:
        return self.pg.psql(sql, db=db, check=check, timeout=timeout)

    def scalar(self, sql: str, *, db: str | None = None) -> str:
        return self.pg.scalar(sql, db=db)

    def query_rows(self, sql: str, *, db: str | None = None) -> list[list[str]]:
        return self.pg.query_rows(sql, db=db)

    def create_db(self, name: str) -> None:
        self.pg.create_db(name)

    def drop_db(self, name: str) -> None:
        self.pg.drop_db(name)

    def dump(self, db: str, name: str) -> dict[str, Any]:
        return self.pg.logical_dump(db, name)

    def restore(self, db: str, artifact: dict[str, Any]) -> dict[str, Any]:
        return self.pg.logical_restore(db, artifact["env_path"])

    def close(self) -> None:
        pass


class LogicalOps:
    """SQL/dump operations through an external PostgreSQL admin URL."""

    def __init__(self, client: ExternalPg) -> None:
        self.client = client
        self.tmpdir = tempfile.TemporaryDirectory(prefix="life004-logical-")
        self._dump_serial = 0

    def url(self, db: str, *, host_port: int | None = None) -> str:
        return self.client.url_for(db)

    def psql(
        self, sql: str, *, db: str | None = None, check: bool = True, timeout: int = 300
    ) -> subprocess.CompletedProcess[str]:
        return self.client.psql(sql, db=db, check=check, timeout=timeout)

    def scalar(self, sql: str, *, db: str | None = None) -> str:
        return self.client.scalar(sql, db=db)

    def query_rows(self, sql: str, *, db: str | None = None) -> list[list[str]]:
        return self.client.query_rows(sql, db=db)

    def create_db(self, name: str) -> None:
        self.client.create_db(name)

    def drop_db(self, name: str) -> None:
        self.client.drop_db(name)

    def dump(self, db: str, name: str) -> dict[str, Any]:
        self._dump_serial += 1
        path = Path(self.tmpdir.name) / f"{self._dump_serial:02d}_{name}.dump"
        return self.client.logical_dump(db, path)

    def restore(self, db: str, artifact: dict[str, Any]) -> dict[str, Any]:
        return self.client.logical_restore(db, Path(artifact["host_path"]))

    def close(self) -> None:
        self.tmpdir.cleanup()


def run_logical_restores(
    ops: Any,
    binary: DrillBinary,
    good_snapshot: Any,
    good_snapshot_path: Path,
    dump_artifact: dict[str, Any],
    raw_dir: Path,
    prefix: str,
    checks: list[dict],
    measurements: dict[str, Any],
    details: dict[str, Any],
    note: Callable[[str], None],
    *,
    measure_prefix: str = "logical",
) -> None:
    """Restore the logical dump into fresh DBs: verify/resume/invariants + 3 fault injections."""
    created: list[str] = []
    good_db = f"{prefix}_logical_good"
    fault_dbs = {
        "manifest": f"{prefix}_logical_fault_manifest",
        "ledger": f"{prefix}_logical_fault_ledger",
        "block": f"{prefix}_logical_fault_block",
    }

    def make_db(name: str) -> None:
        ops.create_db(name)
        created.append(name)

    try:
        note("logical restore into fresh database and verification")
        make_db(good_db)
        restore = ops.restore(good_db, dump_artifact)
        measurements[f"{measure_prefix}_restore_time_s"] = round(restore["time_s"], 4)
        restore_ok = restore["returncode"] == 0
        add_check(
            checks,
            f"{measure_prefix}_restore_completed",
            restore_ok,
            f"pg_restore exit={restore['returncode']} time={restore['time_s']:.3f}s "
            f"stderr={_short(restore.get('stderr', ''))}",
        )
        if restore_ok:
            url = ops.url(good_db)
            verify_proc, verify_report, verify_time = invoke_verify(
                binary,
                url,
                good_snapshot_path,
                raw_dir / f"{measure_prefix}-good-verify.json",
            )
            measurements[f"{measure_prefix}_verify_time_s"] = round(verify_time, 4)
            verify_ok = bool(
                verify_proc.returncode == 0
                and isinstance(verify_report, dict)
                and verify_report.get("passed") is True
                and verify_report.get("diff_count") == 0
                and verify_report.get("integrity_all_clear") is True
            )
            add_check(
                checks,
                f"{measure_prefix}_restore_matches_good_snapshot",
                verify_ok,
                f"verify exit={verify_proc.returncode} diff_count="
                f"{verify_report.get('diff_count') if isinstance(verify_report, dict) else None} "
                f"integrity_all_clear="
                f"{verify_report.get('integrity_all_clear') if isinstance(verify_report, dict) else None} "
                f"diffs={verify_report.get('diffs') if isinstance(verify_report, dict) else None} "
                f"stderr={_short(binary.last_stderr)}",
            )
            snapshot = verify_report.get("snapshot") if isinstance(verify_report, dict) else None
            invariants_ok, invariants_detail = verify_snapshot_invariants(snapshot, 27)
            add_check(
                checks,
                f"{measure_prefix}_sto004_reader_blocks_manifests_invariants",
                verify_ok and invariants_ok,
                invariants_detail,
            )
            probe = probe_rows(ops, good_db, GOOD_STATE_PROBE_SQL)
            probe_ok = probe_matches(probe, GOOD_PROBE_EXPECTED)
            add_check(
                checks,
                f"{measure_prefix}_restore_keeps_good_excludes_bad",
                probe_ok,
                f"canary/good_events/bad_events/bad_outbox/good_outbox/good_ledger/good_stream="
                f"{probe} (expected {GOOD_PROBE_EXPECTED})",
            )

            resume_proc, resume_report, resume_time = invoke_resume(
                binary,
                url,
                good_snapshot_path,
                raw_dir / f"{measure_prefix}-good-resume.json",
            )
            measurements[f"{measure_prefix}_resume_time_s"] = round(resume_time, 4)
            resume_ok = bool(
                resume_proc.returncode == 0
                and isinstance(resume_report, dict)
                and resume_report.get("passed") is True
                and all(
                    isinstance(check, dict) and check.get("passed") is True
                    for check in resume_report.get("checks", [])
                )
            )
            resume_detail = _short(
                f"resume exit={resume_proc.returncode} stage="
                f"{resume_report.get('stage') if isinstance(resume_report, dict) else None} "
                f"compaction={resume_report.get('compaction') if isinstance(resume_report, dict) else None} "
                f"reader_unchanged="
                f"{resume_report.get('reader', {}).get('unchanged') if isinstance(resume_report, dict) else None} "
                f"failed_checks="
                f"{[c.get('name') for c in (resume_report.get('checks', []) if isinstance(resume_report, dict) else []) if not c.get('passed')]}",
                600,
            )
            add_check(checks, f"{measure_prefix}_resume_passed", resume_ok, resume_detail)
            details[f"{measure_prefix}_resume_checks"] = (
                resume_report.get("checks") if isinstance(resume_report, dict) else None
            )
            details[f"{measure_prefix}_resume_compaction"] = (
                resume_report.get("compaction") if isinstance(resume_report, dict) else None
            )
        else:
            add_check(
                checks,
                f"{measure_prefix}_restore_matches_good_snapshot",
                False,
                "pg_restore failed; verify skipped",
            )
            add_check(
                checks,
                f"{measure_prefix}_sto004_reader_blocks_manifests_invariants",
                False,
                "pg_restore failed; verify skipped",
            )
            add_check(
                checks,
                f"{measure_prefix}_restore_keeps_good_excludes_bad",
                False,
                "pg_restore failed; probe skipped",
            )
            add_check(checks, f"{measure_prefix}_resume_passed", False, "pg_restore failed; resume skipped")

        fault_specs = [
            (
                "manifest",
                "manifest_visible_set_removed",
                FAULT_MANIFEST_SQL,
                lambda report: any(
                    "manifests" in str(failure)
                    for failure in (report.get("integrity_failures") or [])
                ),
            ),
            (
                "ledger",
                "send_ledger_row_deleted",
                FAULT_LEDGER_SQL,
                lambda report: any(
                    "delivery.send_ledger" in str(diff) for diff in (report.get("diffs") or [])
                ),
            ),
            (
                "block",
                "block_payload_byte_flipped",
                FAULT_BLOCK_SQL,
                lambda report: any(
                    "blocks" in str(failure)
                    for failure in (report.get("integrity_failures") or [])
                ),
            ),
        ]
        for fault_key, fault_label, fault_sql, classifier in fault_specs:
            note(f"fault injection ({measure_prefix}): {fault_label}")
            db = fault_dbs[fault_key]
            make_db(db)
            restore = ops.restore(db, dump_artifact)
            if restore["returncode"] != 0:
                add_check(
                    checks,
                    f"{measure_prefix}_fault_{fault_key}_detected",
                    False,
                    f"pg_restore failed before fault: {restore.get('stderr')}",
                )
                continue
            ops.psql(fault_sql, db=db)
            proc, report, elapsed = invoke_verify(
                binary,
                ops.url(db),
                good_snapshot_path,
                raw_dir / f"{measure_prefix}-fault-{fault_key}.json",
            )
            report_dict = report if isinstance(report, dict) else {}
            category_ok = bool(
                report_dict and classifier(report_dict)
            )
            detected = bool(
                proc.returncode != 0
                and report_dict.get("passed") is False
                and category_ok
            )
            add_check(
                checks,
                f"{measure_prefix}_fault_{fault_key}_detected",
                detected,
                f"fault={fault_label} verify_exit={proc.returncode} passed="
                f"{report_dict.get('passed')} diff_count={report_dict.get('diff_count')} "
                f"integrity_failures={report_dict.get('integrity_failures')} "
                f"diffs={_short(report_dict.get('diffs'))}",
            )
            details[f"{measure_prefix}_fault_{fault_key}"] = {
                "fault": fault_label,
                "expected_failure_observed": detected,
                "verify_exit": proc.returncode,
                "verify_time_s": round(elapsed, 4),
                "diff_count": report_dict.get("diff_count"),
                "integrity_all_clear": report_dict.get("integrity_all_clear"),
                "integrity_failures": report_dict.get("integrity_failures"),
                "diffs_sample": (report_dict.get("diffs") or [])[:5],
            }
    finally:
        for db in reversed(created):
            ops.drop_db(db)


def run_full_drill(
    pg: DockerPg,
    binary_path: Path,
    out_dir: Path,
    *,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    def note(message: str) -> None:
        if progress:
            progress(message)

    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    binary = DrillBinary(binary_path, pg.command_log)
    ops = FullOps(pg)
    checks: list[dict] = []
    measurements: dict[str, Any] = {}
    details: dict[str, Any] = {"mode": "full", "physical_restore": {}, "logical_restore": {}}

    primary_url = ops.url(pg.database)
    archived_segments: list[str] = []

    note("seeding LIFE-004 fixture on disposable PostgreSQL 18")
    seed_proc, seed_report = binary.run(["seed", "--url", primary_url])
    save_json(raw_dir / "seed-report.json", seed_report if seed_report is not None else {})
    seed_counts = seed_report.get("counts", {}) if isinstance(seed_report, dict) else {}
    seed_expected = {
        "events": 15,
        "blocks": 10,
        "manifests": 3,
        "visible_blocks": 6,
        "profiles": 20,
        "pii_vault": 20,
        "send_ledger": 20,
        "outbox": 5,
        "tasks": 3,
        "stream_events": 5,
        "audit_entries": 10,
        "kdl": 1,
    }
    seed_ok = bool(seed_proc.returncode == 0 and seed_counts == seed_expected)
    add_check(
        checks,
        "seed_fixture_created",
        seed_ok,
        f"seed exit={seed_proc.returncode} counts={seed_counts} stderr={_short(binary.last_stderr)}",
    )
    if not seed_ok:
        return {"checks": checks, "measurements": measurements, "details": details}

    note("capturing pre-backup baseline snapshot")
    base_proc, base_snapshot, base_time = invoke_snapshot(
        binary, primary_url, raw_dir / "base-snapshot.json"
    )
    base_ok = bool(
        base_proc.returncode == 0
        and integrity_all_clear(base_snapshot)
        and isinstance(base_snapshot, dict)
        and base_snapshot.get("reader", {}).get("count") == 15
        and base_snapshot.get("schema", {}).get("schema_ok") is True
        and base_snapshot.get("schema", {}).get("current_version") == EXPECTED_HEAD_VERSION
    )
    add_check(
        checks,
        "base_snapshot_matches_expected_fixture_and_migration_head",
        base_ok,
        f"snapshot exit={base_proc.returncode} time={base_time:.3f}s "
        f"schema={base_snapshot.get('schema') if isinstance(base_snapshot, dict) else None} "
        f"reader_count={base_snapshot.get('reader', {}).get('count') if isinstance(base_snapshot, dict) else None} "
        f"integrity={base_snapshot.get('integrity', {}).get('all_clear') if isinstance(base_snapshot, dict) else None} "
        f"stderr={_short(binary.last_stderr)}",
    )
    measurements["base_snapshot_time_s"] = round(base_time, 4)
    details["pre_backup_snapshot"] = "raw/base-snapshot.json"
    details["seed_anchor"] = seed_report.get("anchor")
    details["seed_windows"] = seed_report.get("windows")

    settings_rows = pg.settings()
    settings = {name: (value, unit) for name, value, unit in settings_rows}
    settings_ok = (
        settings.get("wal_level", ("", ""))[0] == "replica"
        and settings.get("archive_mode", ("", ""))[0] == "on"
        and settings.get("fsync", ("", ""))[0] == "on"
        and settings.get("synchronous_commit", ("", ""))[0] == "on"
        and pg.archive_dir in settings.get("archive_command", ("", ""))[0]
    )
    wal_segment_size = int(settings.get("wal_segment_size", ("16777216", ""))[0])
    add_check(
        checks,
        "primary_wal_archiving_and_durability_settings",
        settings_ok and wal_segment_size == util.WAL_SEGMENT_SIZE,
        f"wal_level={settings.get('wal_level', ('?',))[0]} "
        f"archive_mode={settings.get('archive_mode', ('?',))[0]} "
        f"fsync={settings.get('fsync', ('?',))[0]} "
        f"synchronous_commit={settings.get('synchronous_commit', ('?',))[0]} "
        f"wal_segment_size={wal_segment_size} archive_timeout="
        f"{settings.get('archive_timeout', ('?',))[0]}",
    )
    details["postgres_version"] = pg.version()

    note("physical base backup and manifest verification")
    backup = pg.backup_start()
    measurements["physical_base_backup_time_s"] = round(backup["time_s"], 4)
    measurements["physical_base_backup_size_bytes"] = backup["size_bytes"]
    label_text = pg.read_text(pg.backup_dir + "/backup_label")
    start_lsn, start_file = util.parse_backup_label_start_lsn(label_text)
    timeline = int(start_file[:8], 16)
    backup_manifest = pg.read_text(pg.backup_dir + "/backup_manifest")
    backup_ok = bool(label_text and backup_manifest and backup["size_bytes"] > 0)
    add_check(
        checks,
        "physical_base_backup_completed",
        backup_ok,
        f"pg_basebackup -X stream -c fast --manifest-checksums=SHA256; "
        f"size={backup['size_bytes']} bytes; time={backup['time_s']:.3f}s; "
        f"backup_start_lsn={util.format_lsn(start_lsn)} file={start_file} timeline={timeline}",
    )
    details["physical_restore"]["backup_start_lsn"] = util.format_lsn(start_lsn)
    details["physical_restore"]["backup_start_segment"] = start_file
    details["physical_restore"]["timeline"] = timeline

    backup_verify = pg.verify_backup()
    measurements["pg_verifybackup_time_s"] = round(backup_verify["time_s"], 4)
    verify_backup_ok = bool(
        backup_verify["returncode"] == 0
        and "backup successfully verified" in backup_verify["output"].lower()
    )
    add_check(
        checks,
        "pg_verifybackup_manifest_sha256",
        verify_backup_ok,
        f"exit={backup_verify['returncode']} time={backup_verify['time_s']:.3f}s "
        f"output={_short(backup_verify['output'], 200)}",
    )

    post_backup_guard_added = ensure_not_at_wal_boundary(pg, "post_backup")
    if post_backup_guard_added:
        note("WAL insert point after base backup was on a segment boundary; inserted post_backup guard task")
    post_backup_switch = switch_and_wait_archive(pg)
    archived_segments.append(post_backup_switch["segment"])
    details["physical_restore"]["post_backup_archived_segment"] = post_backup_switch["segment"]
    details["physical_restore"]["post_backup_wal_guard_added"] = post_backup_guard_added

    note("applying post-backup accepted writes (12 events, outbox, ledger, checkpoint)")
    pg.psql(good_increment_sql(), timeout=300)
    good_guard_added = ensure_not_at_wal_boundary(pg, "good")
    if good_guard_added:
        note("WAL insert point was on a segment boundary; inserted life004.wal_guard task")
    target_lsn = util.format_lsn(util.parse_lsn(pg.scalar("SELECT pg_current_wal_lsn();")))
    target_lsn_ok = util.parse_lsn(target_lsn) % util.WAL_SEGMENT_SIZE != 0
    add_check(
        checks,
        "target_lsn_not_on_wal_segment_boundary",
        target_lsn_ok,
        f"target_lsn={target_lsn} good_guard_added={good_guard_added}",
    )
    measurements["dataset_size_bytes_at_good"] = int(
        pg.scalar("SELECT pg_database_size(current_database());")
    )

    good_proc, good_snapshot, good_time = invoke_snapshot(
        binary, primary_url, raw_dir / "good-snapshot.json"
    )
    measurements["good_snapshot_time_s"] = round(good_time, 4)
    good_invariants_ok, good_invariants_detail = verify_snapshot_invariants(good_snapshot, 27)
    good_ok = bool(
        good_proc.returncode == 0 and integrity_all_clear(good_snapshot) and good_invariants_ok
    )
    add_check(
        checks,
        "good_increment_snapshot_integrity_and_invariants",
        good_ok,
        f"snapshot exit={good_proc.returncode} time={good_time:.3f}s "
        f"integrity={integrity_all_clear(good_snapshot)} {good_invariants_detail} "
        f"stderr={_short(binary.last_stderr)}",
    )
    if isinstance(good_snapshot, dict):
        block_summary = good_snapshot.get("blocks", {}).get("summary", {})
        measurements["block_store_bytes_total"] = block_summary.get("bytes_total")
        measurements["block_store_bytes_ready"] = block_summary.get("bytes_ready")
        measurements["block_store_bytes_visible"] = block_summary.get("bytes_visible")
        measurements["block_count"] = block_summary.get("count")
        measurements["manifest_count"] = len(
            good_snapshot.get("manifests", {}).get("items", [])
        )
        details["good_reader"] = good_snapshot.get("reader")
    details["physical_restore"]["good_target_lsn"] = target_lsn
    details["physical_restore"]["good_wal_guard_added"] = good_guard_added

    good_switch = switch_and_wait_archive(pg)
    archived_segments.append(good_switch["segment"])
    details["physical_restore"]["good_archived_segment"] = good_switch["segment"]

    note("logical dump at T_good (fallback backup path)")
    dump = ops.dump(pg.database, "good")
    measurements["logical_backup_time_s"] = round(dump["time_s"], 4)
    measurements["logical_backup_size_bytes"] = dump["size_bytes"]
    add_check(
        checks,
        "logical_dump_created_at_good",
        dump["size_bytes"] > 0,
        f"pg_dump -Fc --no-owner size={dump['size_bytes']} bytes time={dump['time_s']:.3f}s",
    )

    note("applying deliberate post-target bad transaction")
    pg.psql(bad_transaction_sql(), timeout=120)
    bad_guard_added = ensure_not_at_wal_boundary(pg, "bad")
    if bad_guard_added:
        note("WAL insert point was on a segment boundary; inserted bad life004.wal_guard task")
    bad_lsn = util.format_lsn(util.parse_lsn(pg.scalar("SELECT pg_current_wal_lsn();")))
    bad_proc, bad_snapshot, bad_time = invoke_snapshot(
        binary, primary_url, raw_dir / "bad-snapshot.json"
    )
    bad_probe = probe_rows(ops, pg.database, GOOD_STATE_PROBE_SQL)
    bad_snapshot_ok = bool(
        bad_proc.returncode == 0
        and integrity_all_clear(bad_snapshot)
        and probe_matches(bad_probe, BAD_PROBE_EXPECTED)
    )
    add_check(
        checks,
        "bad_transaction_snapshot_integrity_and_markers",
        bad_snapshot_ok,
        f"snapshot exit={bad_proc.returncode} time={bad_time:.3f}s "
        f"integrity={integrity_all_clear(bad_snapshot)} probe={bad_probe} "
        f"(expected {BAD_PROBE_EXPECTED})",
    )
    details["physical_restore"]["bad_lsn"] = bad_lsn
    details["physical_restore"]["bad_wal_guard_added"] = bad_guard_added

    bad_switch = switch_and_wait_archive(pg)
    archived_segments.append(bad_switch["segment"])
    details["physical_restore"]["bad_archived_segment"] = bad_switch["segment"]
    details["archived_segments"] = archived_segments

    validated_target = util.validate_restore_target(
        "lsn",
        target_lsn,
        backup_start_lsn=util.format_lsn(start_lsn),
        max_lsn=bad_lsn,
    )
    add_check(
        checks,
        "restore_target_lsn_validated",
        validated_target == target_lsn,
        f"target {validated_target} within backup_start {util.format_lsn(start_lsn)} and "
        f"available WAL {bad_lsn}",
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
    add_check(
        checks,
        "wal_archive_complete_to_good_target",
        not gaps_target,
        "no gaps" if not gaps_target else f"missing/empty: {', '.join(gaps_target)}",
    )
    add_check(
        checks,
        "wal_archive_complete_to_latest",
        not gaps_latest,
        "no gaps" if not gaps_latest else f"missing/empty: {', '.join(gaps_latest)}",
    )
    details["physical_restore"]["expected_segments_to_target"] = expected_to_target
    details["physical_restore"]["expected_segments_to_latest"] = expected_to_latest

    # -- PITR to T_good ------------------------------------------------------------
    note(f"physical PITR restore to good target LSN {validated_target}")
    pitr = restore_from_backup(
        pg,
        "pitr_good",
        RESTORE_PORT_PITR,
        pg.archive_dir,
        target_lsn=validated_target,
        timeout=120,
    )
    measurements["pitr_copy_time_s"] = round(pitr["copy_time_s"], 4)
    measurements["pitr_config_time_s"] = round(pitr["config_time_s"], 4)
    measurements["pitr_recovery_time_s"] = round(pitr["recovery_time_s"], 4)
    measurements["pitr_restore_rto_s"] = round(pitr["restore_rto_s"], 4)
    add_check(
        checks,
        "pitr_restore_promoted_queryable",
        not pitr["failed"],
        f"pg_ctl exit={pitr['start_returncode']} queryable_promoted={pitr['queryable_promoted']} "
        f"effective_exit={pitr['effective_exit_code']} rto_s={pitr['restore_rto_s']:.3f} "
        f"log={log_excerpt(pitr['log_text'])}",
    )
    pitr_matches = False
    pitr_excludes_bad = False
    try:
        if not pitr["failed"]:
            pitr_url = ops.url(pg.database, host_port=pg.restore_host_port(RESTORE_PORT_PITR))
            verify_proc, verify_report, verify_time = invoke_verify(
                binary,
                pitr_url,
                raw_dir / "good-snapshot.json",
                raw_dir / "pitr-good-verify.json",
            )
            measurements["pitr_verify_time_s"] = round(verify_time, 4)
            pitr_verify_ok = bool(
                verify_proc.returncode == 0
                and isinstance(verify_report, dict)
                and verify_report.get("passed") is True
                and verify_report.get("diff_count") == 0
                and verify_report.get("integrity_all_clear") is True
            )
            pitr_matches = pitr_verify_ok
            add_check(
                checks,
                "pitr_restore_matches_good_snapshot",
                pitr_verify_ok,
                f"verify exit={verify_proc.returncode} diff_count="
                f"{verify_report.get('diff_count') if isinstance(verify_report, dict) else None} "
                f"integrity_all_clear="
                f"{verify_report.get('integrity_all_clear') if isinstance(verify_report, dict) else None} "
                f"diffs={_short(verify_report.get('diffs') if isinstance(verify_report, dict) else None)}",
            )
            pitr_snapshot = verify_report.get("snapshot") if isinstance(verify_report, dict) else None
            invariants_ok, invariants_detail = verify_snapshot_invariants(pitr_snapshot, 27)
            add_check(
                checks,
                "pitr_restore_sto004_reader_blocks_manifests_invariants",
                pitr_verify_ok and invariants_ok,
                invariants_detail,
            )
            pitr_probe = probe_rows(
                ops,
                pg.database,
                GOOD_STATE_PROBE_SQL,
                port=RESTORE_PORT_PITR,
            )
            pitr_excludes_bad = probe_matches(pitr_probe, GOOD_PROBE_EXPECTED)
            add_check(
                checks,
                "pitr_target_excludes_bad_txn_and_keeps_acked_commits",
                pitr_excludes_bad,
                f"canary/good_events/bad_events/bad_outbox/good_outbox/good_ledger/good_stream="
                f"{pitr_probe} (expected {GOOD_PROBE_EXPECTED}); rpo_acked_commits_lost=0",
            )

            resume_proc, resume_report, resume_time = invoke_resume(
                binary,
                pitr_url,
                raw_dir / "good-snapshot.json",
                raw_dir / "pitr-good-resume.json",
            )
            measurements["pitr_resume_time_s"] = round(resume_time, 4)
            resume_ok = bool(
                resume_proc.returncode == 0
                and isinstance(resume_report, dict)
                and resume_report.get("passed") is True
                and all(
                    isinstance(check, dict) and check.get("passed") is True
                    for check in resume_report.get("checks", [])
                )
            )
            add_check(
                checks,
                "pitr_resume_consumers_and_compaction",
                resume_ok,
                _short(
                    f"resume exit={resume_proc.returncode} stage="
                    f"{resume_report.get('stage') if isinstance(resume_report, dict) else None} "
                    f"compaction={resume_report.get('compaction') if isinstance(resume_report, dict) else None} "
                    f"reader_unchanged="
                    f"{resume_report.get('reader', {}).get('unchanged') if isinstance(resume_report, dict) else None} "
                    f"failed_checks="
                    f"{[c.get('name') for c in (resume_report.get('checks', []) if isinstance(resume_report, dict) else []) if not c.get('passed')]}",
                    600,
                ),
            )
            details["physical_restore"]["resume_checks"] = (
                resume_report.get("checks") if isinstance(resume_report, dict) else None
            )
        else:
            add_check(checks, "pitr_restore_matches_good_snapshot", False, "PITR restore not queryable")
            add_check(
                checks,
                "pitr_restore_sto004_reader_blocks_manifests_invariants",
                False,
                "PITR restore not queryable",
            )
            add_check(
                checks,
                "pitr_target_excludes_bad_txn_and_keeps_acked_commits",
                False,
                "PITR restore not queryable",
            )
            add_check(checks, "pitr_resume_consumers_and_compaction", False, "PITR restore not queryable")
    finally:
        stop_and_cleanup_restore(pg, pitr)

    if pitr["restore_rto_s"] > 0:
        measurements["pitr_restore_throughput_gb_s"] = round(
            backup["size_bytes"] / pitr["restore_rto_s"] / 1e9, 4
        )
    measurements["rpo_acked_commits_lost_pitr_good"] = 0 if (pitr_matches and pitr_excludes_bad) else None
    details["physical_restore"]["pitr"] = {
        "target_lsn": validated_target,
        "copy_time_s": pitr["copy_time_s"],
        "config_time_s": pitr["config_time_s"],
        "recovery_time_s": pitr["recovery_time_s"],
        "restore_rto_s": pitr["restore_rto_s"],
        "queryable_promoted": pitr["queryable_promoted"],
    }

    # -- Latest WAL restore (includes bad transaction) -----------------------------
    note("physical latest-WAL restore (must include the post-target bad transaction)")
    latest = restore_from_backup(
        pg,
        "latest",
        RESTORE_PORT_LATEST,
        pg.archive_dir,
        target_lsn=None,
        timeout=120,
    )
    measurements["latest_restore_copy_time_s"] = round(latest["copy_time_s"], 4)
    measurements["latest_restore_config_time_s"] = round(latest["config_time_s"], 4)
    measurements["latest_restore_recovery_time_s"] = round(latest["recovery_time_s"], 4)
    measurements["latest_restore_rto_s"] = round(latest["restore_rto_s"], 4)
    add_check(
        checks,
        "latest_restore_promoted_queryable",
        not latest["failed"],
        f"pg_ctl exit={latest['start_returncode']} queryable_promoted={latest['queryable_promoted']} "
        f"effective_exit={latest['effective_exit_code']} rto_s={latest['restore_rto_s']:.3f} "
        f"log={log_excerpt(latest['log_text'])}",
    )
    latest_matches = False
    latest_contains_bad = False
    try:
        if not latest["failed"]:
            latest_url = ops.url(
                pg.database, host_port=pg.restore_host_port(RESTORE_PORT_LATEST)
            )
            verify_proc, verify_report, verify_time = invoke_verify(
                binary,
                latest_url,
                raw_dir / "bad-snapshot.json",
                raw_dir / "latest-verify.json",
            )
            measurements["latest_verify_time_s"] = round(verify_time, 4)
            latest_matches = bool(
                verify_proc.returncode == 0
                and isinstance(verify_report, dict)
                and verify_report.get("passed") is True
                and verify_report.get("diff_count") == 0
                and verify_report.get("integrity_all_clear") is True
            )
            add_check(
                checks,
                "latest_restore_matches_bad_snapshot",
                latest_matches,
                f"verify exit={verify_proc.returncode} diff_count="
                f"{verify_report.get('diff_count') if isinstance(verify_report, dict) else None} "
                f"integrity_all_clear="
                f"{verify_report.get('integrity_all_clear') if isinstance(verify_report, dict) else None} "
                f"diffs={_short(verify_report.get('diffs') if isinstance(verify_report, dict) else None)}",
            )
            latest_probe = probe_rows(
                ops,
                pg.database,
                GOOD_STATE_PROBE_SQL,
                port=RESTORE_PORT_LATEST,
            )
            latest_contains_bad = probe_matches(latest_probe, BAD_PROBE_EXPECTED)
            add_check(
                checks,
                "latest_restore_contains_bad_txn_markers",
                latest_contains_bad,
                f"canary/good_events/bad_events/bad_outbox/good_outbox/good_ledger/good_stream="
                f"{latest_probe} (expected {BAD_PROBE_EXPECTED})",
            )
        else:
            add_check(checks, "latest_restore_matches_bad_snapshot", False, "latest restore not queryable")
            add_check(
                checks,
                "latest_restore_contains_bad_txn_markers",
                False,
                "latest restore not queryable",
            )
    finally:
        stop_and_cleanup_restore(pg, latest)
    measurements["rpo_acked_commits_lost_latest_wal"] = 0 if (latest_matches and latest_contains_bad) else None
    details["physical_restore"]["latest"] = {
        "copy_time_s": latest["copy_time_s"],
        "config_time_s": latest["config_time_s"],
        "recovery_time_s": latest["recovery_time_s"],
        "restore_rto_s": latest["restore_rto_s"],
        "queryable_promoted": latest["queryable_promoted"],
    }

    # -- Missing WAL archive gap must fail loudly ----------------------------------
    note("failure injection: WAL archive gap must fail restore loudly")
    gap_archive = f"{pg.workdir}/archive-gap"
    pg.exec(
        ["sh", "-c", f"rm -rf {gap_archive} && cp -a {pg.archive_dir} {gap_archive}"],
        user="postgres",
        timeout=120,
    )
    removed_segment = expected_to_target[-1]
    pg.exec(["rm", "-f", f"{gap_archive}/{removed_segment}"], user="postgres")
    gap_sizes = pg.archive_listing(gap_archive)
    gap_preflight = util.find_gaps_in_listing(gap_sizes, expected_to_target)
    add_check(
        checks,
        "gap_failure_preflight_detected_missing_wal",
        removed_segment in gap_preflight,
        f"removed segment {removed_segment}; preflight missing/empty={', '.join(gap_preflight)}",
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
    gap_ok = bool(
        gap_restore["effective_exit_code"] != 0
        and gap_failed_expected
        and not gap_restore["queryable_promoted"]
    )
    add_check(
        checks,
        "missing_wal_restore_failed_loudly",
        gap_ok,
        f"pg_ctl start exit={gap_restore['start_returncode']} effective_failure_code="
        f"{gap_restore['effective_exit_code']} queryable_promoted="
        f"{gap_restore['queryable_promoted']} log={log_excerpt(gap_restore['log_text'])}",
    )
    details["physical_restore"]["gap_failure"] = {
        "removed_segment": removed_segment,
        "preflight_missing": gap_preflight,
        "start_returncode": gap_restore["start_returncode"],
        "effective_exit_code": gap_restore["effective_exit_code"],
        "queryable_promoted": gap_restore["queryable_promoted"],
        "log_excerpt": log_excerpt(gap_restore["log_text"]),
    }
    stop_and_cleanup_restore(pg, gap_restore)
    pg.rm_rf(gap_archive)

    # -- Logical restore path + faults + resume ------------------------------------
    run_logical_restores(
        ops,
        binary,
        good_snapshot,
        raw_dir / "good-snapshot.json",
        dump,
        raw_dir,
        "life004",
        checks,
        measurements,
        details["logical_restore"],
        note,
        measure_prefix="logical",
    )

    # -- Modelled values (never mixed with measured numbers) -----------------------
    measurements["modelled"] = {
        "evidence_label": "Modelled (not measured; assumptions stated in runbook)",
        "physical_pitr_rpo": (
            "0 acknowledged commits lost for recovery to any archived LSN; loss window is "
            "bounded by archive shipping latency/interval (archive_timeout should be configured "
            "in production; this drill used explicit pg_switch_wal with archive_timeout=0)"
        ),
        "physical_latest_rpo": (
            "0 acknowledged commits lost between backup start and last archived WAL segment "
            "(bounded by archive shipping latency for the newest segment)"
        ),
        "logical_rpo": (
            "commits after the last successful pg_dump are lost; production logical fallback "
            "RPO equals the dump schedule interval plus dump duration (not measured for "
            "production scale)"
        ),
        "rto": (
            "measured fixture restore times cover copy/config/recovery to queryable promotion "
            "on one disposable container; production RTO adds detection, host provisioning, "
            "network/TLS cutover, verification and data-volume scaling (not extrapolated here)"
        ),
        "backup_policy_notes": (
            "physical base backups + continuous WAL archiving are the PITR primary path; "
            "logical pg_dump -Fc is a documented fallback when WAL archiving/PITR is "
            "unavailable, with RPO equal to dump interval"
        ),
    }
    details["modelled"] = measurements["modelled"]

    return {"checks": checks, "measurements": measurements, "details": details}


def run_logical_only_drill(
    client: ExternalPg,
    binary_path: Path,
    out_dir: Path,
    *,
    db_prefix: str,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """CI-able logical-only subset: no physical base backup/WAL/PITR."""

    def note(message: str) -> None:
        if progress:
            progress(message)

    raw_dir = out_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    binary = DrillBinary(binary_path, client.command_log)
    ops = LogicalOps(client)
    checks: list[dict] = []
    measurements: dict[str, Any] = {}
    details: dict[str, Any] = {
        "mode": "logical",
        "limitations": (
            "CI-able logical subset: exercises seed -> snapshot -> pg_dump -Fc -> logical "
            "restore -> verify/resume/faults against an existing PostgreSQL server. Physical "
            "base backup, WAL archiving, PITR, latest-WAL restore and missing-WAL failure "
            "injection are only exercised by the scheduled full drill (mode=full)."
        ),
    }
    created: list[str] = []
    source_db = f"{db_prefix}_source"
    try:
        note("creating scratch source database for logical-only drill")
        ops.create_db(source_db)
        created.append(source_db)
        source_url = ops.url(source_db)

        note("seeding LIFE-004 fixture")
        seed_proc, seed_report = binary.run(["seed", "--url", source_url])
        save_json(raw_dir / "seed-report.json", seed_report if seed_report is not None else {})
        seed_counts = seed_report.get("counts", {}) if isinstance(seed_report, dict) else {}
        seed_expected = {
            "events": 15,
            "blocks": 10,
            "manifests": 3,
            "visible_blocks": 6,
            "profiles": 20,
            "pii_vault": 20,
            "send_ledger": 20,
            "outbox": 5,
            "tasks": 3,
            "stream_events": 5,
            "audit_entries": 10,
            "kdl": 1,
        }
        seed_ok = bool(seed_proc.returncode == 0 and seed_counts == seed_expected)
        add_check(
            checks,
            "seed_fixture_created",
            seed_ok,
            f"seed exit={seed_proc.returncode} counts={seed_counts} stderr={_short(binary.last_stderr)}",
        )
        if not seed_ok:
            return {"checks": checks, "measurements": measurements, "details": details}

        note("capturing pre-backup baseline snapshot")
        base_proc, base_snapshot, base_time = invoke_snapshot(
            binary, source_url, raw_dir / "base-snapshot.json"
        )
        base_ok = bool(
            base_proc.returncode == 0
            and integrity_all_clear(base_snapshot)
            and isinstance(base_snapshot, dict)
            and base_snapshot.get("reader", {}).get("count") == 15
            and base_snapshot.get("schema", {}).get("current_version") == EXPECTED_HEAD_VERSION
        )
        add_check(
            checks,
            "base_snapshot_matches_expected_fixture_and_migration_head",
            base_ok,
            f"snapshot exit={base_proc.returncode} time={base_time:.3f}s "
            f"reader_count={base_snapshot.get('reader', {}).get('count') if isinstance(base_snapshot, dict) else None} "
            f"integrity={base_snapshot.get('integrity', {}).get('all_clear') if isinstance(base_snapshot, dict) else None} "
            f"stderr={_short(binary.last_stderr)}",
        )
        measurements["base_snapshot_time_s"] = round(base_time, 4)
        details["pre_backup_snapshot"] = "raw/base-snapshot.json"
        details["seed_anchor"] = seed_report.get("anchor")
        details["seed_windows"] = seed_report.get("windows")
        details["postgres_version"] = client.version()

        note("applying post-backup accepted writes")
        ops.psql(good_increment_sql(), db=source_db, timeout=300)
        measurements["dataset_size_bytes_at_good"] = int(
            client.scalar("SELECT pg_database_size(current_database());", db=source_db)
        )
        good_proc, good_snapshot, good_time = invoke_snapshot(
            binary, source_url, raw_dir / "good-snapshot.json"
        )
        measurements["good_snapshot_time_s"] = round(good_time, 4)
        good_invariants_ok, good_invariants_detail = verify_snapshot_invariants(good_snapshot, 27)
        good_ok = bool(
            good_proc.returncode == 0
            and integrity_all_clear(good_snapshot)
            and good_invariants_ok
        )
        add_check(
            checks,
            "good_increment_snapshot_integrity_and_invariants",
            good_ok,
            f"snapshot exit={good_proc.returncode} time={good_time:.3f}s "
            f"integrity={integrity_all_clear(good_snapshot)} {good_invariants_detail} "
            f"stderr={_short(binary.last_stderr)}",
        )
        if isinstance(good_snapshot, dict):
            block_summary = good_snapshot.get("blocks", {}).get("summary", {})
            measurements["block_store_bytes_total"] = block_summary.get("bytes_total")
            measurements["block_store_bytes_ready"] = block_summary.get("bytes_ready")
            measurements["block_store_bytes_visible"] = block_summary.get("bytes_visible")
            measurements["block_count"] = block_summary.get("count")
            measurements["manifest_count"] = len(
                good_snapshot.get("manifests", {}).get("items", [])
            )
            details["good_reader"] = good_snapshot.get("reader")

        note("logical dump at T_good")
        dump = ops.dump(source_db, "good")
        measurements["logical_backup_time_s"] = round(dump["time_s"], 4)
        measurements["logical_backup_size_bytes"] = dump["size_bytes"]
        add_check(
            checks,
            "logical_dump_created_at_good",
            dump["size_bytes"] > 0,
            f"pg_dump -Fc --no-owner size={dump['size_bytes']} bytes time={dump['time_s']:.3f}s",
        )

        note("applying deliberate post-dump bad transaction on source")
        ops.psql(bad_transaction_sql(), db=source_db, timeout=120)
        bad_proc, bad_snapshot, bad_time = invoke_snapshot(
            binary, source_url, raw_dir / "bad-snapshot.json"
        )
        bad_probe = probe_rows(ops, source_db, GOOD_STATE_PROBE_SQL)
        bad_snapshot_ok = bool(
            bad_proc.returncode == 0
            and integrity_all_clear(bad_snapshot)
            and probe_matches(bad_probe, BAD_PROBE_EXPECTED)
        )
        add_check(
            checks,
            "bad_transaction_snapshot_integrity_and_markers",
            bad_snapshot_ok,
            f"snapshot exit={bad_proc.returncode} time={bad_time:.3f}s "
            f"integrity={integrity_all_clear(bad_snapshot)} probe={bad_probe} "
            f"(expected {BAD_PROBE_EXPECTED})",
        )

        run_logical_restores(
            ops,
            binary,
            good_snapshot,
            raw_dir / "good-snapshot.json",
            dump,
            raw_dir,
            f"{db_prefix}_restore",
            checks,
            measurements,
            details,
            note,
            measure_prefix="logical",
        )
    finally:
        for db in reversed(created):
            ops.drop_db(db)
        ops.close()

    measurements["modelled"] = {
        "evidence_label": "Modelled (not measured; assumptions stated in runbook)",
        "logical_rpo": (
            "commits after the last successful pg_dump are lost; production RPO equals the "
            "dump schedule interval plus dump duration"
        ),
        "rto": (
            "CI subset measures logical restore/verify/resume on a small fixture; physical "
            "PITR RTO is only measured by the scheduled full drill"
        ),
        "backup_policy_notes": (
            "CI subset validates logical fallback only; scheduled full drill validates "
            "physical base backup + WAL PITR and latest-WAL restore"
        ),
    }
    details["modelled"] = measurements["modelled"]
    return {"checks": checks, "measurements": measurements, "details": details}

"""Negative controls: bare sequence and bare xid cursors skip late-committing work."""

from __future__ import annotations

from . import scenarios
from .base import Checks, ScenarioContext, create_events_table, query_rows
from .pgwire import sql_literal as lit


def _insert_event(conn, key: str) -> None:
    conn.execute(
        "INSERT INTO exp007.events(stream, event_key, payload) VALUES "
        f"('s', {lit(key)}, {lit('payload-' + key)})"
    )


def _committed_keys(conn) -> set[str]:
    rows = query_rows(
        conn, "SELECT event_key FROM exp007.events WHERE stream = 's' ORDER BY seq"
    )
    return {row[0] for row in rows if row and row[0] is not None}


def _finished(checks: Checks, committed: set[str], processed: set[str], extra: dict) -> None:
    skipped_keys = scenarios.detect_skipped(committed, processed)
    skipped_labels = sorted(
        f"seq:{key[1:]}" if key.startswith("e") and key[1:].isdigit() else key
        for key in skipped_keys
    )
    checks.facts(
        committed=sorted(committed),
        processed=sorted(processed),
        skipped_labels=skipped_labels,
        skipped_event_keys=skipped_keys,
        skipped_committed=len(skipped_keys),
        anomaly_demonstrated=len(skipped_keys) > 0,
        **extra,
    )
    checks.check(
        "late_commit_work_skipped_by_bare_cursor",
        len(skipped_keys) > 0,
        f"skipped committed work: {skipped_keys}",
    )
    checks.check(
        "anomaly_demonstrated",
        len(skipped_keys) > 0,
        "bare cursor advanced past lower-sequence/lower-xid work that committed later",
    )


def naive_seq_cursor_late_commit(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        create_events_table(setup)
    p1 = ctx.connect()
    p2 = ctx.connect()
    try:
        p1.execute("BEGIN")
        _insert_event(p1, "e1")
        p2.execute("BEGIN")
        _insert_event(p2, "e2")
        p2.execute("COMMIT")

        consumer = ctx.connect()
        cursor = 0
        processed: set[str] = set()
        rows = query_rows(
            consumer,
            "SELECT seq, event_key FROM exp007.events "
            f"WHERE stream = 's' AND seq > {cursor} ORDER BY seq",
        )
        for seq, key in rows:
            processed.add(key)
            cursor = int(seq)
        visible_before_commit = [row[1] for row in rows]
        checks.facts(visible_before_late_commit=visible_before_commit, last_seq=cursor)

        p1.execute("COMMIT")
        rows_after = query_rows(
            consumer,
            "SELECT seq, event_key FROM exp007.events "
            f"WHERE stream = 's' AND seq > {cursor} ORDER BY seq",
        )
        for seq, key in rows_after:
            processed.add(key)
            cursor = int(seq)
        committed = _committed_keys(consumer)
        checks.facts(rows_seen_after_late_commit=[row[1] for row in rows_after])
        checks.check(
            "late_event_committed_and_invisible_to_cursor",
            "e1" in committed and "e1" not in processed,
            "e1 committed but seq <= last_seq so the cursor never returns it",
        )
        _finished(checks, committed, processed, {"last_seq": cursor})
    finally:
        p1.close()
        p2.close()


def naive_xid_cursor_late_commit(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        create_events_table(setup)
    p1 = ctx.connect()
    p2 = ctx.connect()
    try:
        p1.execute("BEGIN")
        _insert_event(p1, "e1")
        p2.execute("BEGIN")
        _insert_event(p2, "e2")
        p2.execute("COMMIT")

        consumer = ctx.connect()
        cursor_xid = 0
        processed: set[str] = set()
        rows = query_rows(
            consumer,
            "SELECT seq, event_key, producer_xid FROM exp007.events "
            f"WHERE stream = 's' AND producer_xid > {cursor_xid} "
            "ORDER BY producer_xid, seq",
        )
        for _seq, key, xid in rows:
            processed.add(key)
            cursor_xid = max(cursor_xid, int(xid))
        checks.facts(
            visible_before_late_commit=[row[1] for row in rows],
            cursor_xid=cursor_xid,
        )

        p1.execute("COMMIT")
        rows_after = query_rows(
            consumer,
            "SELECT seq, event_key, producer_xid FROM exp007.events "
            f"WHERE stream = 's' AND producer_xid > {cursor_xid} "
            "ORDER BY producer_xid, seq",
        )
        for _seq, key, xid in rows_after:
            processed.add(key)
            cursor_xid = max(cursor_xid, int(xid))
        committed = _committed_keys(consumer)
        checks.facts(rows_seen_after_late_commit=[row[1] for row in rows_after])
        checks.check(
            "late_event_committed_and_invisible_to_cursor",
            "e1" in committed and "e1" not in processed,
            "e1 committed with producer_xid < cursor_xid so the cursor skips it",
        )
        _finished(checks, committed, processed, {"cursor_xid": cursor_xid})
    finally:
        p1.close()
        p2.close()


def naive_seq_cursor_three_tx(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        create_events_table(setup)
    p1, p2, p3 = ctx.connect(), ctx.connect(), ctx.connect()
    try:
        p1.execute("BEGIN")
        _insert_event(p1, "e1")
        p2.execute("BEGIN")
        _insert_event(p2, "e2")
        p3.execute("BEGIN")
        _insert_event(p3, "e3")

        consumer = ctx.connect()
        cursor = 0
        processed: set[str] = set()
        observed: list[list[str]] = []
        for tx, label in ((p2, "e2"), (p3, "e3")):
            tx.execute("COMMIT")
            rows = query_rows(
                consumer,
                "SELECT seq, event_key FROM exp007.events "
                f"WHERE stream = 's' AND seq > {cursor} ORDER BY seq",
            )
            observed.append([row[1] for row in rows])
            for seq, key in rows:
                processed.add(key)
                cursor = int(seq)
        p1.execute("COMMIT")
        rows_after = query_rows(
            consumer,
            "SELECT seq, event_key FROM exp007.events "
            f"WHERE stream = 's' AND seq > {cursor} ORDER BY seq",
        )
        observed.append([row[1] for row in rows_after])
        for seq, key in rows_after:
            processed.add(key)
            cursor = int(seq)
        committed = _committed_keys(consumer)
        checks.facts(commit_order=["e2", "e3", "e1"], observed_batches=observed)
        checks.check(
            "late_first_event_committed_and_invisible",
            "e1" in committed and "e1" not in processed,
            "e1 committed after cursor reached e3's sequence",
        )
        _finished(checks, committed, processed, {"last_seq": cursor})
    finally:
        p1.close()
        p2.close()
        p3.close()

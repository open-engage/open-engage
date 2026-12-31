"""Protocol B: snapshot-horizon watermark with idempotent projections and checkpoint CAS."""

from __future__ import annotations

import threading
from typing import Optional

from . import scenarios
from .base import (
    Checks,
    EVENTS_DDL,
    ScenarioContext,
    int_rows,
    query_rows,
    wait_until,
)
from .pgwire import PgConnection, PgError, sql_literal as lit

STREAM = "s"

B_DDL = """
CREATE TABLE exp007.checkpoints (
  stream text PRIMARY KEY,
  checkpoint_xid bigint NOT NULL DEFAULT 0,
  last_seq bigint NOT NULL DEFAULT 0,
  passes integer NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE exp007.projections (
  stream text NOT NULL,
  event_seq bigint NOT NULL,
  event_key text NOT NULL,
  payload text NOT NULL,
  PRIMARY KEY (stream, event_seq)
);
CREATE TABLE exp007.apply_attempts (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stream text NOT NULL,
  event_seq bigint NOT NULL,
  worker text NOT NULL,
  inserted boolean NOT NULL
);
"""


def setup_b(conn: PgConnection) -> None:
    conn.execute(EVENTS_DDL)
    for statement in [s.strip() for s in B_DDL.split(";") if s.strip()]:
        conn.execute(statement)
    conn.execute(
        f"INSERT INTO exp007.checkpoints(stream) VALUES ({lit(STREAM)}) "
        "ON CONFLICT (stream) DO NOTHING"
    )


def insert_event(conn: PgConnection, key: str) -> None:
    conn.execute(
        "INSERT INTO exp007.events(stream, event_key, payload) VALUES "
        f"({lit(STREAM)}, {lit(key)}, {lit('payload-' + key)})"
    )


def seed_committed_events(ctx: ScenarioContext, keys: list[str]) -> None:
    with ctx.connect() as conn:
        for key in keys:
            insert_event(conn, key)


def cas_checkpoint(
    conn: PgConnection, expected_cp: int, horizon: int, max_seq: int = 0
) -> list[list]:
    return query_rows(
        conn,
        f"""
        UPDATE exp007.checkpoints
        SET checkpoint_xid = {horizon},
            last_seq = GREATEST(last_seq, {max_seq}),
            passes = passes + 1,
            updated_at = now()
        WHERE stream = {lit(STREAM)}
          AND checkpoint_xid = {expected_cp}
          AND checkpoint_xid <= {horizon}
        RETURNING checkpoint_xid, last_seq
        """,
    )


def run_pass(
    conn: PgConnection,
    worker: str,
    *,
    barrier: Optional[threading.Barrier] = None,
    crash_before_commit: bool = False,
    skip_update: bool = False,
) -> dict:
    """One ordered-stream pass: RR snapshot -> horizon-filtered rows -> CAS checkpoint."""
    result: dict = {
        "worker": worker,
        "horizon": None,
        "xip": [],
        "expected_checkpoint": None,
        "selected_seq": [],
        "processed_seq": [],
        "inserted_count": 0,
        "replayed_count": 0,
        "stale": False,
        "stale_reason": None,
        "crash": False,
        "new_checkpoint": None,
    }
    conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    horizon = conn.int_scalar(
        "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint"
    )
    xip_rows = query_rows(
        conn,
        "SELECT x::text FROM pg_snapshot_xip(pg_current_snapshot()) AS x ORDER BY 1",
    )
    expected_cp = conn.int_scalar(
        f"SELECT checkpoint_xid FROM exp007.checkpoints WHERE stream = {lit(STREAM)}"
    )
    rows = query_rows(
        conn,
        f"""
        SELECT seq, event_key, payload, producer_xid
        FROM exp007.events
        WHERE stream = {lit(STREAM)}
          AND producer_xid >= {expected_cp}
          AND producer_xid < {horizon}
        ORDER BY seq
        """,
    )
    result["horizon"] = int(horizon)
    result["expected_checkpoint"] = int(expected_cp)
    result["xip"] = [row[0] for row in xip_rows if row and row[0] is not None]
    result["selected_seq"] = [int(row[0]) for row in rows]

    if barrier is not None:
        barrier.wait(timeout=10)
    if skip_update and crash_before_commit:
        conn.close_abrupt()
        result["crash"] = True
        result["processed_seq"] = [int(row[0]) for row in rows]
        return result

    processed: list[int] = []
    inserted_count = 0
    replayed_count = 0
    try:
        for seq, key, payload, _producer_xid in rows:
            event_seq = int(seq)
            inserted_rows = query_rows(
                conn,
                f"""
                INSERT INTO exp007.projections(stream, event_seq, event_key, payload)
                VALUES ({lit(STREAM)}, {event_seq}, {lit(key)}, {lit(payload)})
                ON CONFLICT (stream, event_seq) DO NOTHING
                RETURNING event_seq
                """,
            )
            inserted = len(inserted_rows) == 1
            conn.execute(
                "INSERT INTO exp007.apply_attempts(stream, event_seq, worker, inserted) "
                f"VALUES ({lit(STREAM)}, {event_seq}, {lit(worker)}, "
                f"{'TRUE' if inserted else 'FALSE'})"
            )
            processed.append(event_seq)
            if inserted:
                inserted_count += 1
            else:
                replayed_count += 1

        if crash_before_commit:
            result.update(
                processed_seq=processed,
                inserted_count=inserted_count,
                replayed_count=replayed_count,
                crash=True,
            )
            conn.close_abrupt()
            return result

        if skip_update:
            conn.execute("ROLLBACK")
            result.update(
                processed_seq=processed,
                inserted_count=inserted_count,
                replayed_count=replayed_count,
                stale=True,
                stale_reason="effects_only_staged",
            )
            return result

        max_seq = max(processed) if processed else 0
        updated = cas_checkpoint(conn, int(expected_cp), int(horizon), max_seq)
        if len(updated) != 1:
            conn.execute("ROLLBACK")
            result.update(
                processed_seq=processed,
                inserted_count=inserted_count,
                replayed_count=replayed_count,
                stale=True,
                stale_reason="checkpoint_cas_zero_rows",
            )
            return result
        conn.execute("COMMIT")
        result.update(
            processed_seq=processed,
            inserted_count=inserted_count,
            replayed_count=replayed_count,
            new_checkpoint=int(updated[0][0]),
        )
        return result
    except PgError as exc:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        if exc.code == "40001":
            result.update(
                processed_seq=processed,
                inserted_count=inserted_count,
                replayed_count=replayed_count,
                stale=True,
                stale_reason="pg_error_40001",
                stale_message=exc.message,
            )
            return result
        raise


def _projection_keys(conn: PgConnection) -> set[str]:
    rows = query_rows(conn, "SELECT event_key FROM exp007.projections ORDER BY event_seq")
    return {row[0] for row in rows if row and row[0] is not None}


def _committed_keys(conn: PgConnection) -> set[str]:
    rows = query_rows(conn, "SELECT event_key FROM exp007.events ORDER BY seq")
    return {row[0] for row in rows if row and row[0] is not None}


def _finalize_b(
    checks: Checks,
    conn: PgConnection,
    processed_order: Optional[list[int]] = None,
    extra: Optional[dict] = None,
) -> None:
    committed = _committed_keys(conn)
    processed = _projection_keys(conn)
    skipped = scenarios.detect_skipped(committed, processed)
    duplicate_rows = int(
        conn.int_scalar(
            "SELECT count(*) - count(DISTINCT event_seq) FROM exp007.projections"
        )
    )
    replay_attempts = int(
        conn.int_scalar(
            "SELECT count(*) FROM exp007.apply_attempts WHERE inserted = FALSE"
        )
    )
    inserted_attempts = int(
        conn.int_scalar(
            "SELECT count(*) FROM exp007.apply_attempts WHERE inserted = TRUE"
        )
    )
    checkpoint = int(conn.int_scalar("SELECT checkpoint_xid FROM exp007.checkpoints"))
    last_seq = int(conn.int_scalar("SELECT last_seq FROM exp007.checkpoints"))
    projection_count = int(conn.int_scalar("SELECT count(*) FROM exp007.projections"))
    processed_seq = (
        processed_order
        if processed_order is not None
        else int_rows(conn, "SELECT event_seq FROM exp007.projections ORDER BY event_seq")
    )
    facts = {
        "committed_events": sorted(committed),
        "processed_events": sorted(processed),
        "skipped_event_keys": skipped,
        "skipped_committed": len(skipped),
        "duplicate_effects": duplicate_rows,
        "duplicate_processing_attempts": replay_attempts,
        "inserted_attempts": inserted_attempts,
        "projection_rows": projection_count,
        "stale_worker_rejected": int(checks._facts.get("stale_worker_rejected", 0)),
        "final_checkpoint_xid": checkpoint,
        "final_last_seq": last_seq,
        "processed_seq_order": processed_seq,
    }
    if extra:
        facts.update(extra)
    checks.facts(**facts)
    checks.check(
        "no_committed_event_skipped",
        len(skipped) == 0,
        f"skipped keys: {skipped}",
    )
    checks.check(
        "no_duplicate_effects",
        duplicate_rows == 0,
        f"duplicate projection rows: {duplicate_rows}",
    )
    checks.check(
        "projection_covers_committed_events",
        projection_count == len(committed),
        f"projections={projection_count} committed={len(committed)}",
    )


def _reduce_stale(results: list[dict], checks: Checks) -> int:
    stale = sum(1 for r in results if r.get("stale"))
    checks.facts(stale_worker_rejected=stale)
    return stale


def proto_b_late_commit_producer(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    p1, p2 = ctx.connect(), ctx.connect()
    worker = ctx.connect()
    try:
        p1.execute("BEGIN")
        insert_event(p1, "e1")
        p2.execute("BEGIN")
        insert_event(p2, "e2")
        p2.execute("COMMIT")

        pass1 = run_pass(worker, "w1")
        checks.check(
            "active_producer_pins_horizon_and_blocks_early_commit",
            pass1["processed_seq"] == [] and pass1["selected_seq"] == [],
            f"pass1 selected={pass1['selected_seq']} horizon={pass1['horizon']}",
        )
        p1.execute("COMMIT")
        pass2 = run_pass(worker, "w1")
        checks.facts(
            pass1_horizon=pass1["horizon"],
            pass1_xip=pass1["xip"],
            pass1_selected_seq=pass1["selected_seq"],
            pass2_horizon=pass2["horizon"],
            pass2_selected_seq=pass2["selected_seq"],
            pass2_processed_seq=pass2["processed_seq"],
        )
        checks.check(
            "late_commit_processed_in_sequence_order_after_horizon_advances",
            pass2["processed_seq"] == [1, 2],
            f"pass2 processed {pass2['processed_seq']}",
        )
        checks.check(
            "first_pass_advanced_checkpoint_only_to_horizon",
            pass1["new_checkpoint"] == pass1["horizon"],
            f"checkpoint={pass1['new_checkpoint']} horizon={pass1['horizon']}",
        )
        _reduce_stale([pass1, pass2], checks)
        _finalize_b(checks, worker, processed_order=pass1["processed_seq"] + pass2["processed_seq"])
    finally:
        p1.close()
        p2.close()
        worker.close()


def proto_b_abort_late_tx(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    p1, p2 = ctx.connect(), ctx.connect()
    worker = ctx.connect()
    try:
        p1.execute("BEGIN")
        insert_event(p1, "e1")
        p2.execute("BEGIN")
        insert_event(p2, "e2")
        p2.execute("COMMIT")
        pass1 = run_pass(worker, "w1")
        p1.execute("ROLLBACK")
        pass2 = run_pass(worker, "w1")
        checks.facts(
            pass1_horizon=pass1["horizon"],
            pass1_processed_seq=pass1["processed_seq"],
            pass2_horizon=pass2["horizon"],
            pass2_processed_seq=pass2["processed_seq"],
            aborted_event_visible=False,
        )
        checks.check(
            "aborted_event_never_applied",
            "e1" not in _projection_keys(worker)
            and worker.int_scalar("SELECT count(*) FROM exp007.projections") == 1,
            "only committed e2 projected",
        )
        checks.check(
            "committed_event_processed_after_abort",
            pass2["processed_seq"] == [2],
            f"pass2 processed {pass2['processed_seq']}",
        )
        _reduce_stale([pass1, pass2], checks)
        _finalize_b(checks, worker, processed_order=pass1["processed_seq"] + pass2["processed_seq"])
    finally:
        p1.close()
        p2.close()
        worker.close()


def proto_b_three_tx_late_commit(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    producers = [ctx.connect() for _ in range(3)]
    worker = ctx.connect()
    commit_order = [3, 2, 1]
    try:
        for idx, producer in enumerate(producers, start=1):
            producer.execute("BEGIN")
            insert_event(producer, f"e{idx}")
        pass_batches: list[list[int]] = []
        processed_order: list[int] = []
        all_results: list[dict] = []
        for task_id in commit_order:
            producers[task_id - 1].execute("COMMIT")
            res = run_pass(worker, "w1")
            all_results.append(res)
            pass_batches.append(res["processed_seq"])
            processed_order.extend(res["processed_seq"])
        final_res = run_pass(worker, "w1")
        all_results.append(final_res)
        pass_batches.append(final_res["processed_seq"])
        processed_order.extend(final_res["processed_seq"])
        checks.facts(
            insert_order=[1, 2, 3],
            commit_order=commit_order,
            pass_processed_batches=pass_batches,
        )
        checks.check(
            "all_three_processed_in_sequence_order",
            processed_order == [1, 2, 3],
            f"processed order {processed_order} batches {pass_batches}",
        )
        _reduce_stale(all_results, checks)
        _finalize_b(checks, worker, processed_order=processed_order)
    finally:
        for producer in producers:
            producer.close()
        worker.close()


def proto_b_long_tx_pins_horizon(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    long_tx, producer, worker = ctx.connect(), ctx.connect(), ctx.connect()
    try:
        long_tx.execute("BEGIN")
        long_xid = long_tx.int_scalar("SELECT txid_current()")
        producer.execute("BEGIN")
        insert_event(producer, "e1")
        event_xid = producer.int_scalar(
            "SELECT producer_xid FROM exp007.events WHERE event_key = 'e1'"
        )
        producer.execute("COMMIT")

        stalled = run_pass(worker, "w1")
        committed_during_stall = int(
            worker.int_scalar("SELECT count(*) FROM exp007.events")
        )
        processed_during_stall = int(
            worker.int_scalar("SELECT count(*) FROM exp007.projections")
        )
        checks.check(
            "long_tx_horizon_stalls_ordered_consumer",
            stalled["processed_seq"] == []
            and committed_during_stall == 1
            and processed_during_stall == 0,
            f"stalled={stalled} committed={committed_during_stall}",
        )
        checks.check(
            "event_xid_at_or_above_pinned_horizon",
            event_xid >= stalled["horizon"] == long_xid,
            f"event_xid={event_xid} horizon={stalled['horizon']} long_xid={long_xid}",
        )
        long_tx.execute("ROLLBACK")
        released = run_pass(worker, "w1")
        checks.facts(
            long_tx_xid=long_xid,
            event_producer_xid=event_xid,
            pinned_horizon=stalled["horizon"],
            committed_during_stall=committed_during_stall,
            processed_during_stall=processed_during_stall,
            released_horizon=released["horizon"],
            processed_after_release=len(released["processed_seq"]),
            pass_stale_flags=[stalled["stale"], released["stale"]],
        )
        checks.check(
            "committed_event_processed_after_long_tx_release",
            released["processed_seq"] == [1],
            f"released processed {released['processed_seq']}",
        )
        checks.check(
            "stall_never_skipped_committed_work",
            released["new_checkpoint"] == released["horizon"],
            "checkpoint advanced only after release",
        )
        _reduce_stale([stalled, released], checks)
        _finalize_b(checks, worker, processed_order=stalled["processed_seq"] + released["processed_seq"])
    finally:
        long_tx.close()
        producer.close()
        worker.close()


def _concurrent_passes(ctx: ScenarioContext, workers: list[str]) -> list[dict]:
    barrier = threading.Barrier(len(workers))
    results: list[Optional[dict]] = [None] * len(workers)
    errors: list[str] = []
    lock = threading.Lock()

    def work(index: int) -> None:
        conn = ctx.connect()
        try:
            results[index] = run_pass(conn, workers[index], barrier=barrier)
        except Exception as exc:
            with lock:
                errors.append(f"{workers[index]}: {type(exc).__name__}: {exc}")
        finally:
            conn.close()

    threads = [
        threading.Thread(target=work, args=(i,), daemon=True) for i in range(len(workers))
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
    if errors or any(result is None for result in results):
        raise RuntimeError(f"concurrent pass failure: {errors}")
    return [result for result in results if result is not None]


def proto_b_stale_worker_checkpoint_fencing(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    seed_committed_events(ctx, ["e1", "e2"])
    results = _concurrent_passes(ctx, ["w1", "w2"])
    stale = _reduce_stale(results, checks)
    winners = [r for r in results if not r["stale"]]
    with ctx.connect() as observer:
        checks.facts(
            concurrent_workers=2,
            winners=[r["worker"] for r in winners],
            stale_reasons=sorted(str(r["stale_reason"]) for r in results if r["stale"]),
            result_processed=[r["processed_seq"] for r in results],
        )
        checks.check(
            "exactly_one_worker_advances_checkpoint",
            len(winners) == 1 and stale == 1,
            f"winners={[r['worker'] for r in winners]} stale={stale}",
        )
        checks.check(
            "stale_worker_rejected_by_rr_conflict_or_cas",
            stale >= 1,
            f"stale reasons={[r['stale_reason'] for r in results]}",
        )
        winner_order = winners[0]["processed_seq"] if winners else []
        _finalize_b(checks, observer, processed_order=winner_order)
    checks.check(
        "stale_worker_left_no_projection_changes",
        checks._facts.get("duplicate_effects") == 0
        and checks._facts.get("projection_rows") == 2,
        f"projection rows={checks._facts.get('projection_rows')}",
    )


def proto_b_stale_checkpoint_predicate(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    seed_committed_events(ctx, ["e1"])
    worker = ctx.connect()
    try:
        first = run_pass(worker, "w1")
        checkpoint_before = int(
            worker.int_scalar("SELECT checkpoint_xid FROM exp007.checkpoints")
        )
        horizon = int(
            worker.int_scalar(
                "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint"
            )
        )
        stale_rows = cas_checkpoint(worker, 0, max(horizon, checkpoint_before + 100), 1)
        checkpoint_after = int(
            worker.int_scalar("SELECT checkpoint_xid FROM exp007.checkpoints")
        )
        checks.facts(
            checkpoint_before=checkpoint_before,
            checkpoint_after=checkpoint_after,
            stale_cas_rows=len(stale_rows),
            stale_worker_rejected=1 if len(stale_rows) == 0 else 0,
        )
        checks.check(
            "stale_expected_checkpoint_cas_rejects",
            len(stale_rows) == 0 and checkpoint_after == checkpoint_before,
            f"rows={len(stale_rows)} before={checkpoint_before} after={checkpoint_after}",
        )
        checks.check(
            "first_pass_processed_event",
            first["processed_seq"] == [1],
            f"processed={first['processed_seq']}",
        )
        _finalize_b(checks, worker, processed_order=first["processed_seq"])
    finally:
        worker.close()


def proto_b_crash_before_commit_atomic(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    seed_committed_events(ctx, ["e1"])
    crashed = ctx.connect()
    observer, worker = ctx.connect(), ctx.connect()
    try:
        crash_result = run_pass(crashed, "crashed", crash_before_commit=True)
        rolled_back = wait_until(
            lambda: observer.int_scalar("SELECT count(*) FROM exp007.projections") == 0
            and observer.int_scalar("SELECT count(*) FROM exp007.apply_attempts") == 0
            and observer.int_scalar("SELECT checkpoint_xid FROM exp007.checkpoints") == 0,
            timeout_s=3.0,
        )
        checks.facts(
            crash_staged_seq=crash_result["processed_seq"],
            crash_rolled_back_all=rolled_back,
            stale_worker_rejected=0,
        )
        checks.check(
            "crash_before_commit_rolls_back_effects_and_checkpoint",
            rolled_back,
            f"staged={crash_result['processed_seq']}",
        )
        fresh = run_pass(worker, "w2")
        checks.check(
            "fresh_worker_processes_after_rollback",
            fresh["processed_seq"] == [1] and fresh["inserted_count"] == 1,
            f"fresh={fresh}",
        )
        _finalize_b(checks, observer, processed_order=fresh["processed_seq"])
    finally:
        crashed.close()
        observer.close()
        worker.close()


def proto_b_effect_committed_crash_replay_idempotent(
    ctx: ScenarioContext, checks: Checks
) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    seed_committed_events(ctx, ["e1"])
    pre_crash, worker = ctx.connect(), ctx.connect()
    try:
        pre_crash.execute(
            "INSERT INTO exp007.projections(stream, event_seq, event_key, payload) "
            "SELECT stream, seq, event_key, payload FROM exp007.events WHERE event_key = 'e1'"
        )
        pre_crash.execute(
            "INSERT INTO exp007.apply_attempts(stream, event_seq, worker, inserted) "
            "SELECT stream, seq, 'dead-worker', TRUE FROM exp007.events WHERE event_key = 'e1'"
        )
        checkpoint_after_crash = int(
            pre_crash.int_scalar("SELECT checkpoint_xid FROM exp007.checkpoints")
        )
        replay = run_pass(worker, "w2")
        checks.facts(
            pre_crash_checkpoint=checkpoint_after_crash,
            replay_processed_seq=replay["processed_seq"],
            replay_inserted_count=replay["inserted_count"],
            replay_replayed_count=replay["replayed_count"],
            stale_worker_rejected=0,
        )
        checks.check(
            "pre_crash_effect_left_checkpoint_unchanged",
            checkpoint_after_crash == 0,
            f"checkpoint={checkpoint_after_crash}",
        )
        checks.check(
            "replay_logs_idempotent_not_inserted",
            replay["replayed_count"] == 1 and replay["inserted_count"] == 0,
            f"replay={replay}",
        )
        checks.check(
            "replay_attempt_recorded_as_inserted_false",
            worker.int_scalar(
                "SELECT count(*) FROM exp007.apply_attempts "
                "WHERE worker = 'w2' AND inserted = FALSE"
            )
            == 1,
            "w2 logged inserted=false",
        )
        _finalize_b(checks, worker, processed_order=replay["processed_seq"])
    finally:
        pre_crash.close()
        worker.close()


def proto_b_concurrent_projection_refresh(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_b(setup)
    seed_committed_events(ctx, ["e1", "e2", "e3"])
    results = _concurrent_passes(ctx, ["w1", "w2", "w3"])
    stale = _reduce_stale(results, checks)
    winners = [r for r in results if not r["stale"]]
    with ctx.connect() as observer:
        checks.facts(
            concurrent_workers=3,
            winner_count=len(winners),
            stale_reasons=sorted(str(r["stale_reason"]) for r in results if r["stale"]),
        )
        checks.check(
            "single_concurrent_winner",
            len(winners) == 1 and stale == 2,
            f"winners={len(winners)} stale={stale}",
        )
        checks.check(
            "all_events_projected_once",
            observer.int_scalar("SELECT count(*) FROM exp007.projections") == 3,
            "projection count 3",
        )
        winner_order = winners[0]["processed_seq"] if winners else []
        _finalize_b(checks, observer, processed_order=winner_order)


def proto_b_seeded_interleavings(ctx: ScenarioContext, checks: Checks) -> None:
    count = 5
    permutation = scenarios.commit_permutation(ctx.seed, count)
    with ctx.connect() as setup:
        setup_b(setup)
    producers = [ctx.connect() for _ in range(count)]
    worker = ctx.connect()
    try:
        for idx, producer in enumerate(producers, start=1):
            producer.execute("BEGIN")
            insert_event(producer, f"e{idx}")
        pass_batches: list[list[int]] = []
        processed_order: list[int] = []
        all_results: list[dict] = []
        for producer_index in permutation:
            producers[producer_index].execute("COMMIT")
            res = run_pass(worker, "w1")
            all_results.append(res)
            pass_batches.append(res["processed_seq"])
            processed_order.extend(res["processed_seq"])
        final_res = run_pass(worker, "w1")
        all_results.append(final_res)
        pass_batches.append(final_res["processed_seq"])
        processed_order.extend(final_res["processed_seq"])
        checks.facts(
            schedule_seed=ctx.seed,
            permutation=permutation,
            expected_processed_order=[idx + 1 for idx in range(count)],
            pass_processed_batches=pass_batches,
            processed_seq_order=processed_order,
        )
        checks.check(
            "seeded_interleavings_processed_in_sequence_order",
            processed_order == [1, 2, 3, 4, 5],
            f"processed={processed_order} batches={pass_batches}",
        )
        checks.check(
            "seeded_interleavings_never_skipped",
            len(processed_order) == count and len(set(processed_order)) == count,
            f"processed={processed_order}",
        )
        _reduce_stale(all_results, checks)
        _finalize_b(checks, worker, processed_order=processed_order)
    finally:
        for producer in producers:
            producer.close()
        worker.close()

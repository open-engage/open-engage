"""Protocol A: row-state task claims with skip-locked, lease expiry and fencing tokens."""

from __future__ import annotations

import threading
import time
from typing import Optional

from . import scenarios
from .base import Checks, ScenarioContext, int_rows, query_rows
from .pgwire import PgConnection, sql_literal as lit

TASK_DDL = """
CREATE TABLE exp007.tasks (
  id bigint PRIMARY KEY,
  status text NOT NULL DEFAULT 'pending',
  available_at timestamptz NOT NULL DEFAULT now(),
  attempts integer NOT NULL DEFAULT 0,
  lease_id bigint,
  lease_until timestamptz,
  fencing_token bigint NOT NULL DEFAULT 0,
  payload text,
  completed_at timestamptz
);
CREATE SEQUENCE exp007.lease_seq;
CREATE TABLE exp007.effects (
  task_id bigint PRIMARY KEY,
  lease_id bigint NOT NULL,
  fencing_token bigint NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now()
);
"""


def setup_a(conn: PgConnection) -> None:
    for statement in [s.strip() for s in TASK_DDL.split(";") if s.strip()]:
        conn.execute(statement)


def claim(conn: PgConnection, ttl_ms: int = 150) -> Optional[tuple[int, int, int]]:
    rows = query_rows(
        conn,
        f"""
        WITH candidate AS (
          SELECT id FROM exp007.tasks
          WHERE (status = 'pending' AND available_at <= now())
             OR (status = 'claimed' AND lease_until < now())
          ORDER BY id
          FOR UPDATE SKIP LOCKED
          LIMIT 1
        )
        UPDATE exp007.tasks t
        SET status = 'claimed',
            attempts = t.attempts + 1,
            lease_id = nextval('exp007.lease_seq'),
            lease_until = now() + interval '{int(ttl_ms)} milliseconds',
            fencing_token = t.fencing_token + 1
        FROM candidate c
        WHERE t.id = c.id
        RETURNING t.id, t.lease_id, t.fencing_token
        """,
    )
    if not rows:
        return None
    task_id, lease_id, fence = rows[0]
    return int(task_id), int(lease_id), int(fence)


def complete_sql(claim_row: tuple[int, int, int]) -> str:
    task_id, lease_id, fence = claim_row
    return f"""
        WITH updated AS (
          UPDATE exp007.tasks
          SET status = 'done', completed_at = now()
          WHERE id = {task_id}
            AND status = 'claimed'
            AND lease_id = {lease_id}
            AND fencing_token = {fence}
            AND lease_until >= now()
          RETURNING id, lease_id, fencing_token
        )
        INSERT INTO exp007.effects(task_id, lease_id, fencing_token)
        SELECT id, lease_id, fencing_token FROM updated
        ON CONFLICT (task_id) DO NOTHING
        RETURNING task_id
        """


def complete(conn: PgConnection, claim_row: tuple[int, int, int]) -> bool:
    rows = query_rows(conn, complete_sql(claim_row))
    return len(rows) == 1


def seed_tasks(conn: PgConnection, task_ids: list[int]) -> None:
    if not task_ids:
        return
    values = ", ".join(f"({int(i)}, {lit('payload-' + str(i))})" for i in task_ids)
    conn.execute(f"INSERT INTO exp007.tasks(id, payload) VALUES {values}")


def complete_claim(worker: PgConnection, claim_row: Optional[tuple[int, int, int]]) -> bool:
    if claim_row is None:
        return False
    return complete(worker, claim_row)


def _effects(conn: PgConnection) -> list[int]:
    return int_rows(conn, "SELECT task_id FROM exp007.effects ORDER BY task_id")


def _finalize_a(
    checks: Checks,
    conn: PgConnection,
    committed_ids: list[int],
    processed_order: Optional[list[int]] = None,
    extra: Optional[dict] = None,
) -> None:
    processed_ids = _effects(conn)
    duplicate_rows = conn.int_scalar(
        "SELECT count(*) - count(DISTINCT task_id) FROM exp007.effects"
    )
    failed_tasks = conn.int_scalar(
        "SELECT count(*) FROM exp007.tasks WHERE status <> 'done'"
    )
    skipped = scenarios.detect_skipped(committed_ids, processed_ids)
    facts = {
        "committed_tasks": sorted(set(committed_ids)),
        "processed_tasks": sorted(set(processed_ids)),
        "skipped_task_ids": skipped,
        "skipped_committed": len(skipped),
        "duplicate_effects": int(duplicate_rows),
        "failed_or_unfinished_tasks": int(failed_tasks),
        "stale_worker_rejected": int(checks._facts.get("stale_worker_rejected", 0)),
    }
    if processed_order is not None:
        facts["processed_order"] = processed_order
    if extra:
        facts.update(extra)
    checks.facts(**facts)
    checks.check(
        "no_committed_task_skipped",
        len(skipped) == 0,
        f"skipped task ids: {skipped}",
    )
    checks.check(
        "no_duplicate_effects",
        int(duplicate_rows) == 0,
        f"duplicate effect rows: {duplicate_rows}",
    )
    checks.check(
        "all_tasks_completed_once",
        int(failed_tasks) == 0 and len(processed_ids) == len(set(committed_ids)),
        f"unfinished tasks: {failed_tasks}; effects={len(processed_ids)} committed={len(set(committed_ids))}",
    )


def proto_a_late_commit_producer(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
    p1, p2 = ctx.connect(), ctx.connect()
    worker = ctx.connect()
    try:
        p1.execute("BEGIN")
        p1.execute("INSERT INTO exp007.tasks(id, payload) VALUES (1, 'task-1')")
        p2.execute("BEGIN")
        p2.execute("INSERT INTO exp007.tasks(id, payload) VALUES (2, 'task-2')")
        p2.execute("COMMIT")

        first = claim(worker)
        first_ok = complete_claim(worker, first)
        second_while_open = claim(worker)
        checks.facts(
            first_claimed=first[0] if first else None,
            claim_while_producer_open=second_while_open[0] if second_while_open else None,
        )
        checks.check(
            "late_producer_invisible_until_commit",
            second_while_open is None,
            "uncommitted task 1 is not claimable",
        )

        p1.execute("COMMIT")
        second = claim(worker)
        second_ok = complete_claim(worker, second)
        checks.check("both_claims_completed", first_ok and second_ok, f"{first_ok=} {second_ok=}")
        _finalize_a(
            checks,
            worker,
            [1, 2],
            processed_order=[first[0], second[0]] if first and second else [],
            extra={"out_of_id_order": bool(first and second and first[0] > second[0])},
        )
    finally:
        p1.close()
        p2.close()
        worker.close()


def proto_a_three_tx_late_commit(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
    producers = [ctx.connect() for _ in range(3)]
    worker = ctx.connect()
    order = [3, 2, 1]
    try:
        for idx, producer in enumerate(producers, start=1):
            producer.execute("BEGIN")
            producer.execute(
                f"INSERT INTO exp007.tasks(id, payload) VALUES ({idx}, 'task-{idx}')"
            )
        processed_order: list[int] = []
        for task_id in order:
            producers[task_id - 1].execute("COMMIT")
            while True:
                claimed = claim(worker)
                if claimed is None:
                    break
                if not complete(worker, claimed):
                    checks.check("claim_completes", False, f"claim {claimed} failed")
                processed_order.append(claimed[0])
        checks.facts(insert_order=[1, 2, 3], commit_order=order)
        _finalize_a(checks, worker, [1, 2, 3], processed_order=processed_order)
        checks.check(
            "claims_visible_in_commit_order",
            processed_order == order,
            f"processed {processed_order} expected {order}",
        )
    finally:
        for producer in producers:
            producer.close()
        worker.close()


def proto_a_stale_worker_and_lease_expiry(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, [1])
    w1, w2 = ctx.connect(), ctx.connect()
    try:
        stale_count = 0
        first = claim(w1, ttl_ms=150)
        checks.check("first_worker_claims", first is not None and first[0] == 1, str(first))
        assert first is not None
        w2.execute("SELECT pg_sleep(0.30)")
        second = claim(w2, ttl_ms=150)
        checks.check(
            "expired_lease_reclaimed_with_new_fencing_token",
            second is not None
            and second[0] == 1
            and second[1] != first[1]
            and second[2] > first[2],
            f"first={first} second={second}",
        )
        assert second is not None
        if not complete(w1, first):
            stale_count += 1
        second_ok = complete(w2, second)
        if not complete(w1, first):
            stale_count += 1
        checks.facts(stale_worker_rejected=stale_count)
        checks.check("stale_worker_rejected", stale_count == 2, f"stale rejections={stale_count}")
        checks.check("new_lease_worker_completes", second_ok, str(second))
        _finalize_a(checks, w2, [1], processed_order=[1])
    finally:
        w1.close()
        w2.close()


def proto_a_crash_before_complete_commit(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, [1])
    w1 = ctx.connect()
    observer, w2, stale = ctx.connect(), ctx.connect(), ctx.connect()
    try:
        first = claim(w1, ttl_ms=150)
        assert first is not None
        w1.execute("BEGIN")
        staged = query_rows(w1, complete_sql(first))
        checks.check("completion_staged_before_crash", len(staged) == 1, str(staged))
        w1.close_abrupt()
        observer.execute("SELECT pg_sleep(0.30)")
        status = observer.scalar("SELECT status FROM exp007.tasks WHERE id = 1")
        effects_after_crash = observer.int_scalar("SELECT count(*) FROM exp007.effects")
        checks.check(
            "uncommitted_completion_rolled_back",
            status != "done" and effects_after_crash == 0,
            f"status={status} effects={effects_after_crash}",
        )
        stale_ok = complete(stale, first)
        second = claim(w2, ttl_ms=150)
        second_ok = complete_claim(w2, second)
        checks.facts(
            crash_rolled_back=True,
            stale_worker_rejected=0 if stale_ok else 1,
        )
        checks.check("stale_worker_rejected", not stale_ok, "old lease cannot complete after crash")
        checks.check("reclaimed_and_completed", second is not None and second_ok, str(second))
        _finalize_a(checks, observer, [1], processed_order=[1])
    finally:
        w1.close()
        observer.close()
        w2.close()
        stale.close()


def proto_a_crash_after_claim(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, [1])
    w1 = ctx.connect()
    observer, stale, w2 = ctx.connect(), ctx.connect(), ctx.connect()
    try:
        first = claim(w1, ttl_ms=150)
        assert first is not None
        w1.close_abrupt()
        observer.execute("SELECT pg_sleep(0.30)")
        status = observer.scalar("SELECT status FROM exp007.tasks WHERE id = 1")
        effects = observer.int_scalar("SELECT count(*) FROM exp007.effects")
        checks.check(
            "crashed_claim_leaves_task_claimed_without_effect",
            status == "claimed" and effects == 0,
            f"status={status} effects={effects}",
        )
        stale_ok = complete(stale, first)
        second = claim(w2, ttl_ms=150)
        second_ok = complete_claim(w2, second)
        checks.facts(crash_after_claim=True, stale_worker_rejected=0 if stale_ok else 1)
        checks.check("stale_worker_rejected", not stale_ok, "crashed worker lease cannot complete")
        checks.check(
            "lease_reclaimed_by_second_worker",
            second is not None and second[2] > first[2] and second_ok,
            f"first={first} second={second}",
        )
        _finalize_a(checks, observer, [1], processed_order=[1], extra={"attempts": observer.int_scalar("SELECT attempts FROM exp007.tasks WHERE id = 1")})
    finally:
        w1.close()
        observer.close()
        stale.close()
        w2.close()


def proto_a_crash_after_complete_commit(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, [1])
    w1 = ctx.connect()
    observer, other = ctx.connect(), ctx.connect()
    try:
        first = claim(w1, ttl_ms=5000)
        assert first is not None
        w1.execute("BEGIN")
        rows = query_rows(w1, complete_sql(first))
        w1.execute("COMMIT")
        w1.close_abrupt()
        status = observer.scalar("SELECT status FROM exp007.tasks WHERE id = 1")
        effects = observer.int_scalar("SELECT count(*) FROM exp007.effects")
        next_claim = claim(other)
        checks.facts(
            crash_after_commit_persisted=status == "done" and effects == 1 and len(rows) == 1,
            stale_worker_rejected=0,
        )
        checks.check(
            "committed_completion_survives_crash",
            status == "done" and effects == 1 and len(rows) == 1,
            f"status={status} effects={effects}",
        )
        checks.check("completed_task_not_reclaimed", next_claim is None, str(next_claim))
        _finalize_a(checks, observer, [1], processed_order=[1])
    finally:
        w1.close()
        observer.close()
        other.close()


def proto_a_concurrent_claim_skip_locked(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, [1, 2])
    holder, worker = ctx.connect(), ctx.connect()
    try:
        holder.execute("BEGIN")
        holder.execute("SELECT id FROM exp007.tasks WHERE id = 1 FOR UPDATE")
        first = claim(worker, ttl_ms=5000)
        checks.facts(locked_task_id=1, first_claimed=first[0] if first else None)
        checks.check(
            "skip_locked_claims_unlocked_task",
            first is not None and first[0] == 2,
            f"claimed {first} while task 1 row locked",
        )
        holder.execute("COMMIT")
        second = claim(worker, ttl_ms=5000)
        checks.facts(second_claimed=second[0] if second else None, stale_worker_rejected=0)
        checks.check(
            "locked_task_claimed_after_release",
            second is not None and second[0] == 1,
            f"claimed {second} after release",
        )
        checks.check(
            "both_claims_completed",
            complete_claim(worker, first) and complete_claim(worker, second),
            "",
        )
        _finalize_a(checks, worker, [1, 2], processed_order=[2, 1])
    finally:
        holder.close()
        worker.close()


def proto_a_concurrent_consumers_seeded(ctx: ScenarioContext, checks: Checks) -> None:
    task_count = 8
    worker_count = 4
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, list(range(1, task_count + 1)))
    barrier = threading.Barrier(worker_count)
    claims_by_worker: list[list[int]] = [[] for _ in range(worker_count)]
    failures: list[str] = []
    lock = threading.Lock()

    def consume(index: int) -> None:
        conn = ctx.connect()
        try:
            barrier.wait(timeout=5)
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                claimed = claim(conn, ttl_ms=5000)
                if claimed is None:
                    done = conn.int_scalar(
                        "SELECT count(*) FROM exp007.tasks WHERE status = 'done'"
                    )
                    if done >= task_count:
                        return
                    time.sleep(0.005)
                    continue
                ok = complete(conn, claimed)
                with lock:
                    claims_by_worker[index].append(claimed[0])
                    if not ok:
                        failures.append(f"worker {index} failed to complete {claimed}")
        except Exception as exc:
            with lock:
                failures.append(f"worker {index} error: {type(exc).__name__}: {exc}")
        finally:
            conn.close()

    threads = [
        threading.Thread(target=consume, args=(i,), daemon=True) for i in range(worker_count)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)
    all_claims = [task_id for claims in claims_by_worker for task_id in claims]
    duplicate_claims = len(all_claims) - len(set(all_claims))
    with ctx.connect() as observer:
        checks.facts(
            worker_count=worker_count,
            seeded_tasks=task_count,
            claims_per_worker=[len(c) for c in claims_by_worker],
            duplicate_claims=duplicate_claims,
            stale_worker_rejected=0,
        )
        checks.check(
            "all_workers_finished_without_error",
            not failures and all(not t.is_alive() for t in threads),
            "; ".join(failures),
        )
        checks.check(
            "each_task_claimed_exactly_once",
            sorted(all_claims) == list(range(1, task_count + 1)),
            f"claims={sorted(all_claims)}",
        )
        checks.check("no_duplicate_claims", duplicate_claims == 0, f"duplicates={duplicate_claims}")
        _finalize_a(checks, observer, list(range(1, task_count + 1)))


def proto_a_unaffected_by_long_tx(ctx: ScenarioContext, checks: Checks) -> None:
    with ctx.connect() as setup:
        setup_a(setup)
        seed_tasks(setup, [1, 2, 3])
    long_tx, worker = ctx.connect(), ctx.connect()
    try:
        long_tx.execute("BEGIN")
        long_xid = long_tx.int_scalar("SELECT txid_current()")
        processed_order: list[int] = []
        while True:
            claimed = claim(worker, ttl_ms=5000)
            if claimed is None:
                break
            if not complete(worker, claimed):
                checks.check("claim_completes", False, f"claim {claimed} failed")
            processed_order.append(claimed[0])
        checks.facts(
            long_tx_open_during_processing=True,
            long_tx_xid=long_xid,
            processed_during_long_tx=processed_order,
            stale_worker_rejected=0,
        )
        checks.check(
            "row_state_claims_ignore_long_tx_horizon",
            sorted(processed_order) == [1, 2, 3],
            f"processed while long tx open: {processed_order}",
        )
        long_tx.execute("ROLLBACK")
        _finalize_a(checks, worker, [1, 2, 3], processed_order=processed_order)
    finally:
        long_tx.close()
        worker.close()


def proto_a_seeded_interleavings(ctx: ScenarioContext, checks: Checks) -> None:
    count = 5
    permutation = scenarios.commit_permutation(ctx.seed, count)
    with ctx.connect() as setup:
        setup_a(setup)
    producers = [ctx.connect() for _ in range(count)]
    worker = ctx.connect()
    try:
        for producer_index, producer in enumerate(producers):
            task_id = producer_index + 1
            producer.execute("BEGIN")
            producer.execute(
                f"INSERT INTO exp007.tasks(id, payload) VALUES ({task_id}, 'task-{task_id}')"
            )
        processed_order: list[int] = []
        for producer_index in permutation:
            producers[producer_index].execute("COMMIT")
            while True:
                claimed = claim(worker)
                if claimed is None:
                    break
                if not complete(worker, claimed):
                    checks.check("claim_completes", False, f"claim {claimed} failed")
                processed_order.append(claimed[0])
        checks.facts(
            schedule_seed=ctx.seed,
            concern="row-state queue claim order follows commit visibility, not id order",
            permutation=permutation,
            expected_processed_order=[idx + 1 for idx in permutation],
            stale_worker_rejected=0,
        )
        _finalize_a(
            checks,
            worker,
            list(range(1, count + 1)),
            processed_order=processed_order,
        )
        checks.check(
            "all_committed_tasks_processed_in_commit_visibility_order",
            processed_order == [idx + 1 for idx in permutation],
            f"processed={processed_order} expected={[idx + 1 for idx in permutation]}",
        )
    finally:
        for producer in producers:
            producer.close()
        worker.close()

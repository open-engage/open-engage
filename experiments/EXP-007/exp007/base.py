"""Shared scenario plumbing for the EXP-007 harness (real PostgreSQL connections only)."""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional

from .pgwire import PgConnection, PgError, sql_literal as lit

SCHEMA = "exp007"
DEFAULT_CONN = {
    "host": "127.0.0.1",
    "port": 55443,
    "user": "openengage",
    "password": "oe_test_pass",
    "database": "postgres",
}


class ScenarioContext:
    def __init__(self, conn_kwargs: dict, run: int, seed: int):
        self.conn_kwargs = dict(conn_kwargs)
        self.run = run
        self.seed = seed
        self._connections: list[PgConnection] = []
        self._lock = threading.Lock()

    def connect(self) -> PgConnection:
        conn = PgConnection(**self.conn_kwargs).connect()
        with self._lock:
            self._connections.append(conn)
        return conn

    def reset_schema(self) -> None:
        with self.connect() as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
            conn.execute(f"CREATE SCHEMA {SCHEMA}")

    def cleanup(self) -> None:
        with self._lock:
            conns = list(self._connections)
        for conn in conns:
            try:
                conn.close()
            except Exception:
                pass


class Checks:
    def __init__(self, scenario: str, protocol: str, run: int, seed: int):
        self.scenario = scenario
        self.protocol = protocol
        self.run = run
        self.seed = seed
        self.items: list[dict] = []
        self._facts: dict = {}

    def check(self, name: str, passed: bool, detail: str = "", required: bool = True) -> bool:
        self.items.append(
            {
                "scenario": self.scenario,
                "protocol": self.protocol,
                "run": self.run,
                "name": name,
                "required": bool(required),
                "passed": bool(passed),
                "detail": str(detail),
            }
        )
        return bool(passed)

    def facts(self, **values) -> None:
        self._facts.update(values)

    def passed(self) -> bool:
        return bool(self.items) and all(
            item["passed"] for item in self.items if item["required"]
        )

    def flat_checks(self) -> list[dict]:
        return list(self.items)


def run_scenario(
    ctx: ScenarioContext,
    scenario: str,
    protocol: str,
    fn: Callable[[ScenarioContext, Checks], None],
) -> tuple[dict, list[dict]]:
    checks = Checks(scenario, protocol, ctx.run, ctx.seed)
    error: Optional[str] = None
    try:
        ctx.reset_schema()
        fn(ctx, checks)
    except Exception as exc:  # keep the suite running, but fail the scenario loudly
        error = f"{type(exc).__name__}: {exc}"
        checks.check("scenario_completed_without_error", False, error)
        checks.facts(error=error)
    finally:
        ctx.cleanup()
    record = {
        "scenario": scenario,
        "protocol": protocol,
        "run": ctx.run,
        "seed": ctx.seed,
        "passed": checks.passed() and error is None,
        "facts": checks._facts,
        "checks": checks.flat_checks(),
    }
    return record, checks.flat_checks()


def query_rows(conn: PgConnection, sql: str) -> list[list[Optional[str]]]:
    result = conn.execute(sql)
    return result.rows


def int_rows(conn: PgConnection, sql: str) -> list[int]:
    return [int(row[0]) for row in query_rows(conn, sql) if row and row[0] is not None]


EVENTS_DDL = f"""
CREATE TABLE {SCHEMA}.events (
  seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stream text NOT NULL,
  event_key text NOT NULL,
  payload text NOT NULL,
  producer_xid bigint NOT NULL DEFAULT txid_current()
)
"""


def create_events_table(conn: PgConnection) -> None:
    conn.execute(EVENTS_DDL)


def wait_until(predicate: Callable[[], bool], timeout_s: float = 5.0, interval_s: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval_s)
    return predicate()

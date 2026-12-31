"""Disposable PostgreSQL 18 container and psql/Tool wrappers for EXP-008."""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

LABEL_KEY = "open-engage.benchmark"
LABEL_VALUE = "disposable-pg18"
PG_USER = "openengage"
PG_PASSWORD = "oe_test_pass"
PG_DB = "postgres"
PG_WORKDIR = "/var/lib/postgresql/exp008"
RESTORE_PORT_PITR = 5440
RESTORE_PORT_LATEST = 5441
RESTORE_PORT_GAP = 5442


class PgError(RuntimeError):
    """Raised when a disposable container or PostgreSQL command fails."""


class DockerPg:
    def __init__(
        self,
        container: str = "oe-pg18-exp008",
        port: int = 55470,
        user: str = PG_USER,
        password: str = PG_PASSWORD,
        database: str = PG_DB,
        workdir: str = PG_WORKDIR,
    ) -> None:
        self.container = container
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.workdir = workdir
        self.archive_dir = f"{workdir}/archive"
        self.backup_dir = f"{workdir}/backup/base"
        self.logical_dir = f"{workdir}/logical"
        self.command_log: list[str] = []
        self._timing_commands: list[dict] = []

    # -- command plumbing -------------------------------------------------
    def _run(
        self,
        command: list[str],
        *,
        input_text: str | None = None,
        timeout: int = 180,
        check: bool = True,
        record: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        display = " ".join(command)
        if input_text is not None:
            display += f"  <stdin: {len(input_text)} bytes>"
        if record:
            self.command_log.append(display)
        try:
            proc = subprocess.run(
                command,
                input=input_text,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            if check:
                raise PgError(f"command timed out after {timeout}s: {display}") from exc
            return subprocess.CompletedProcess(
                command, 124, exc.stdout or "", (exc.stderr or "") + "\nTIMEOUT"
            )
        if check and proc.returncode != 0:
            raise PgError(
                f"command failed (exit {proc.returncode}): {display}\n"
                f"stdout: {proc.stdout[-4000:]}\nstderr: {proc.stderr[-4000:]}"
            )
        return proc

    def docker_label(self) -> str:
        proc = subprocess.run(
            [
                "docker",
                "inspect",
                "-f",
                f'{{{{index .Config.Labels "{LABEL_KEY}"}}}}',
                self.container,
            ],
            capture_output=True,
            text=True,
        )
        return proc.stdout.strip() if proc.returncode == 0 else ""

    def container_exists(self) -> bool:
        proc = subprocess.run(
            ["docker", "container", "inspect", self.container],
            capture_output=True,
            text=True,
        )
        return proc.returncode == 0

    def ensure_no_unowned_container(self) -> None:
        if not self.container_exists():
            return
        label = self.docker_label()
        if label != LABEL_VALUE:
            raise PgError(
                f"container {self.container} exists with label {LABEL_KEY}={label!r} "
                f"(expected {LABEL_VALUE!r}); refusing to touch it"
            )

    # -- lifecycle --------------------------------------------------------
    def provision(self) -> None:
        self.ensure_no_unowned_container()
        if self.container_exists():
            # A previous interrupted EXP-008 run left our own labeled container.
            self.remove()
        archive_command = (
            f"test ! -f {self.archive_dir}/%f && mkdir -p {self.archive_dir} "
            f"&& cp %p {self.archive_dir}/%f"
        )
        command = [
            "docker",
            "run",
            "-d",
            "--name",
            self.container,
            "--label",
            f"{LABEL_KEY}={LABEL_VALUE}",
            "-p",
            f"127.0.0.1:{self.port}:5432",
            "-e",
            f"POSTGRES_USER={self.user}",
            "-e",
            f"POSTGRES_PASSWORD={self.password}",
            "-e",
            f"POSTGRES_DB={self.database}",
            "postgres:18",
            "-c",
            "wal_level=replica",
            "-c",
            "archive_mode=on",
            "-c",
            f"archive_command={archive_command}",
            "-c",
            "fsync=on",
            "-c",
            "synchronous_commit=on",
            "-c",
            "archive_timeout=0",
        ]
        self._run(command, timeout=120)
        try:
            self.wait_ready()
            self.exec(
                ["mkdir", "-p", f"{self.workdir}/backup", f"{self.workdir}/logical", self.archive_dir],
                user="postgres",
                timeout=30,
            )
        except Exception:
            self.remove()
            raise

    def wait_ready(self, timeout: int = 90) -> None:
        deadline = time.monotonic() + timeout
        last_error = ""
        while time.monotonic() < deadline:
            proc = self._run(
                [
                    "docker",
                    "exec",
                    "-e",
                    f"PGPASSWORD={self.password}",
                    self.container,
                    "psql",
                    "-X",
                    "-q",
                    "-A",
                    "-t",
                    "-h",
                    "127.0.0.1",
                    "-p",
                    "5432",
                    "-U",
                    self.user,
                    "-d",
                    self.database,
                    "-c",
                    "SELECT 1",
                ],
                check=False,
                record=False,
                timeout=10,
            )
            if proc.returncode == 0 and proc.stdout.strip() == "1":
                return
            last_error = (proc.stderr or proc.stdout).strip()
            time.sleep(0.25)
        raise PgError(
            f"container {self.container} did not become ready within {timeout}s: {last_error}"
        )

    def remove(self) -> None:
        if not self.container_exists():
            return
        label = self.docker_label()
        if label != LABEL_VALUE:
            raise PgError(
                f"container {self.container} label {LABEL_KEY}={label!r}; refusing to remove"
            )
        self._run(["docker", "rm", "-f", self.container], timeout=60)

    # -- exec / psql ------------------------------------------------------
    def exec(
        self,
        args: list[str],
        *,
        user: str = "postgres",
        stdin: str | None = None,
        env: dict[str, str] | None = None,
        timeout: int = 180,
        check: bool = True,
        record: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        command = ["docker", "exec", "-i"]
        if user:
            command += ["-u", user]
        for key, value in (env or {}).items():
            command += ["-e", f"{key}={value}"]
        command += [self.container] + args
        return self._run(
            command, input_text=stdin, timeout=timeout, check=check, record=record
        )

    def psql(
        self,
        sql: str,
        *,
        db: str | None = None,
        port: int | None = None,
        tuples_only: bool = True,
        timeout: int = 300,
        check: bool = True,
        record: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        args = [
            "psql",
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-h",
            "127.0.0.1",
            "-p",
            str(port or 5432),
            "-U",
            self.user,
            "-d",
            db or self.database,
        ]
        if tuples_only:
            args += ["-A", "-t", "-F", "|"]
        args += ["-f", "-"]
        return self.exec(
            args,
            stdin=sql,
            env={"PGPASSWORD": self.password},
            timeout=timeout,
            check=check,
            record=record,
        )

    def scalar(
        self, sql: str, *, db: str | None = None, port: int | None = None, timeout: int = 120
    ) -> str:
        proc = self.psql(sql, db=db, port=port, tuples_only=True, timeout=timeout)
        lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        if not lines:
            return ""
        return lines[-1]

    def query_rows(
        self, sql: str, *, db: str | None = None, port: int | None = None, timeout: int = 300
    ) -> list[list[str]]:
        proc = self.psql(sql, db=db, port=port, tuples_only=True, timeout=timeout)
        rows: list[list[str]] = []
        for line in proc.stdout.splitlines():
            if line == "":
                continue
            rows.append(line.split("|"))
        return rows

    # -- filesystem helpers inside container ------------------------------
    def du_bytes(self, path: str) -> int:
        proc = self.exec(["du", "-sb", path], user="root", timeout=60)
        return int(proc.stdout.split()[0])

    def archive_listing(self, directory: str | None = None) -> dict[str, int]:
        proc = self.exec(
            ["find", directory or self.archive_dir, "-maxdepth", "1", "-type", "f", "-printf", "%f %s\\n"],
            user="root",
            timeout=60,
        )
        sizes: dict[str, int] = {}
        for line in proc.stdout.splitlines():
            parts = line.strip().split()
            if len(parts) == 2:
                sizes[parts[0]] = int(parts[1])
        return sizes

    def read_text(self, path: str) -> str:
        return self.exec(["cat", path], user="root", timeout=30).stdout

    def write_text(self, path: str, content: str) -> None:
        self.exec(
            ["sh", "-c", f"cat > {path}"], user="postgres", stdin=content, timeout=30
        )

    def append_text(self, path: str, content: str) -> None:
        self.exec(
            ["sh", "-c", f"cat >> {path}"], user="postgres", stdin=content, timeout=30
        )

    def rm_rf(self, path: str) -> None:
        self.exec(["rm", "-rf", path], user="postgres", timeout=120)

    def settings(self) -> list[tuple[str, str, str]]:
        names = [
            "archive_command",
            "archive_mode",
            "archive_timeout",
            "autovacuum",
            "checkpoint_timeout",
            "fsync",
            "full_page_writes",
            "max_wal_size",
            "min_wal_size",
            "server_version",
            "shared_buffers",
            "synchronous_commit",
            "timezone",
            "wal_compression",
            "wal_level",
            "wal_segment_size",
            "work_mem",
            "maintenance_work_mem",
            "max_connections",
        ]
        quoted = ", ".join("'" + name.replace("'", "''") + "'" for name in names)
        rows = self.query_rows(
            "SELECT name, setting, COALESCE(unit, '') FROM pg_settings "
            f"WHERE name IN ({quoted}) ORDER BY name;"
        )
        return [(r[0], r[1], r[2] if len(r) > 2 else "") for r in rows if len(r) >= 2]

    def version(self) -> str:
        return self.scalar("SELECT version();")

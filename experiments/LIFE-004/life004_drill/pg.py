"""Disposable PostgreSQL 18 container and PostgreSQL tool wrappers for LIFE-004.

The full drill runs every PostgreSQL tool and SQL probe inside one fresh
disposable `postgres:18` container. Restore postmasters are started from copies
of the base backup inside that same container, listening on container ports
5440/5441/5442 published on host ports `port+10/+11/+12` so the Rust
`life004-drill` binary running on the host can verify them.
"""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

LABEL_KEY = "open-engage.benchmark"
LABEL_VALUE = "disposable-pg18"
PG_USER = "openengage"
PG_PASSWORD = "oe_test_pass"
PG_DB = "postgres"
PG_WORKDIR = "/var/lib/postgresql/life004"
PG_BIN = "/usr/lib/postgresql/18/bin"
RESTORE_PORT_PITR = 5440
RESTORE_PORT_LATEST = 5441
RESTORE_PORT_GAP = 5442
HOST_RESTORE_PORT_OFFSET = 10


class PgError(RuntimeError):
    """Raised when a disposable container or PostgreSQL command fails."""


class DockerPg:
    def __init__(
        self,
        container: str = "oe-pg18-life004",
        port: int = 55520,
        user: str = PG_USER,
        password: str = PG_PASSWORD,
        database: str = PG_DB,
        workdir: str = PG_WORKDIR,
        image: str = "postgres:18",
    ) -> None:
        self.container = container
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.workdir = workdir
        self.image = image
        self.archive_dir = f"{workdir}/archive"
        self.backup_dir = f"{workdir}/backup/base"
        self.logical_dir = f"{workdir}/logical"
        self.restore_dir = f"{workdir}/restore"
        self.command_log: list[str] = []

    def restore_host_port(self, internal_port: int) -> int:
        return self.port + HOST_RESTORE_PORT_OFFSET + (internal_port - RESTORE_PORT_PITR)

    # -- command plumbing -------------------------------------------------
    def _run(
        self,
        command: list[str],
        *,
        input_text: str | None = None,
        input_bytes: bytes | None = None,
        timeout: int = 180,
        check: bool = True,
        record: bool = True,
        text: bool = True,
    ) -> subprocess.CompletedProcess:
        display = " ".join(command)
        if input_text is not None:
            display += f"  <stdin: {len(input_text)} bytes>"
        if record:
            self.command_log.append(display)
        try:
            proc = subprocess.run(
                command,
                input=input_bytes if input_bytes is not None else input_text,
                capture_output=True,
                text=text,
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
            # A previous interrupted LIFE-004 run left our own labeled container.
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
            "-p",
            f"127.0.0.1:{self.restore_host_port(RESTORE_PORT_PITR)}:{RESTORE_PORT_PITR}",
            "-p",
            f"127.0.0.1:{self.restore_host_port(RESTORE_PORT_LATEST)}:{RESTORE_PORT_LATEST}",
            "-p",
            f"127.0.0.1:{self.restore_host_port(RESTORE_PORT_GAP)}:{RESTORE_PORT_GAP}",
            "-e",
            f"POSTGRES_USER={self.user}",
            "-e",
            f"POSTGRES_PASSWORD={self.password}",
            "-e",
            f"POSTGRES_DB={self.database}",
            self.image,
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
                [
                    "mkdir",
                    "-p",
                    f"{self.workdir}/backup",
                    f"{self.workdir}/logical",
                    f"{self.workdir}/restore",
                    self.archive_dir,
                ],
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

    # -- database, dump and restore helpers -------------------------------
    def create_db(self, name: str) -> None:
        self.psql(f'CREATE DATABASE "{name}";', db=self.database, tuples_only=False)

    def drop_db(self, name: str) -> None:
        self.psql(
            f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE);',
            db=self.database,
            tuples_only=False,
            check=False,
        )

    def logical_dump(self, db: str, name: str) -> dict:
        path = f"{self.logical_dir}/{name}.dump"
        self.rm_rf(path)
        t0 = time.perf_counter()
        self.exec(
            [
                "pg_dump",
                "-Fc",
                "--no-owner",
                "-h",
                "127.0.0.1",
                "-p",
                "5432",
                "-U",
                self.user,
                "-d",
                db,
                "-f",
                path,
            ],
            env={"PGPASSWORD": self.password},
            timeout=300,
        )
        elapsed = time.perf_counter() - t0
        size = self.stat_size(path)
        return {"env_path": path, "size_bytes": size, "time_s": elapsed}

    def logical_restore(self, db: str, dump_path: str) -> dict:
        t0 = time.perf_counter()
        proc = self.exec(
            [
                "pg_restore",
                "--no-owner",
                "--exit-on-error",
                "-h",
                "127.0.0.1",
                "-p",
                "5432",
                "-U",
                self.user,
                "-d",
                db,
                dump_path,
            ],
            env={"PGPASSWORD": self.password},
            check=False,
            timeout=300,
        )
        elapsed = time.perf_counter() - t0
        return {
            "time_s": elapsed,
            "returncode": proc.returncode,
            "stderr": proc.stderr[-2000:],
            "stdout": proc.stdout[-1000:],
        }

    # -- filesystem helpers inside container ------------------------------
    def du_bytes(self, path: str) -> int:
        proc = self.exec(["du", "-sb", path], user="root", timeout=60)
        return int(proc.stdout.split()[0])

    def stat_size(self, path: str) -> int:
        proc = self.exec(["stat", "-c", "%s", path], user="root", timeout=60)
        return int(proc.stdout.strip())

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

    def postgres_tool(self, args: list[str], *, timeout: int = 120, check: bool = True) -> subprocess.CompletedProcess[str]:
        return self.exec(args, user="postgres", check=check, timeout=timeout)

    def backup_start(self) -> dict:
        self.rm_rf(self.backup_dir)
        t0 = time.perf_counter()
        self.exec(
            [
                "pg_basebackup",
                "-D",
                self.backup_dir,
                "-h",
                "127.0.0.1",
                "-p",
                "5432",
                "-U",
                self.user,
                "-w",
                "-X",
                "stream",
                "-c",
                "fast",
                "--manifest-checksums=SHA256",
            ],
            env={"PGPASSWORD": self.password},
            timeout=300,
        )
        elapsed = time.perf_counter() - t0
        return {"time_s": elapsed, "size_bytes": self.du_bytes(self.backup_dir)}

    def verify_backup(self) -> dict:
        t0 = time.perf_counter()
        proc = self.postgres_tool(
            [f"{PG_BIN}/pg_verifybackup", self.backup_dir], timeout=120, check=False
        )
        elapsed = time.perf_counter() - t0
        output = (proc.stdout + "\n" + proc.stderr).strip()
        return {
            "time_s": elapsed,
            "returncode": proc.returncode,
            "output": output,
        }


def parse_postgres_url(url: str) -> dict[str, str | int]:
    """Parse a postgres:// URL without external dependencies."""
    from urllib.parse import parse_qs, unquote, urlparse

    parsed = urlparse(url)
    if parsed.scheme not in ("postgres", "postgresql"):
        raise PgError(f"unsupported PostgreSQL URL scheme: {parsed.scheme!r}")
    if not parsed.hostname:
        raise PgError(f"PostgreSQL URL has no host: {url!r}")
    query = parse_qs(parsed.query)
    return {
        "host": parsed.hostname,
        "port": int(parsed.port or 5432),
        "user": unquote(parsed.username or "postgres"),
        "password": unquote(parsed.password or ""),
        "database": unquote(parsed.path.lstrip("/") or "postgres"),
        "query": parsed.query,
        "sslmode": (query.get("sslmode") or [""])[0],
    }


class ExternalPg:
    """psql/pg_dump/pg_restore client for an existing PostgreSQL admin URL.

    Used by the CI-able `logical` mode. PostgreSQL tools run either through
    `postgres:18` containers with host networking (default when Docker is
    available) or local binaries (`LIFE004_LOGICAL_CLIENT=local`). CI runners
    using `docker run --network host` can reach the service container on
    127.0.0.1.
    """

    def __init__(self, admin_url: str, *, client_mode: str = "auto") -> None:
        self.admin_url = admin_url
        self.params = parse_postgres_url(admin_url)
        self.command_log: list[str] = []
        if client_mode == "auto":
            client_mode = "docker"
        if client_mode not in ("docker", "local"):
            raise PgError(f"unsupported client mode: {client_mode!r}")
        self.client_mode = client_mode
        self.image = "postgres:18"

    def url_for(self, db: str) -> str:
        host = self.params["host"]
        port = self.params["port"]
        user = self.params["user"]
        password = self.params["password"]
        query = f"?{self.params['query']}" if self.params["query"] else ""
        return f"postgres://{user}:{password}@{host}:{port}/{db}{query}"

    def _base_command(self, tool_args: list[str], *, mount: str | None = None, stdin: bool = False) -> list[str]:
        params = self.params
        if self.client_mode == "local":
            command = tool_args
            self.command_log.append(" ".join(command))
            return command
        command = ["docker", "run", "--rm"]
        if stdin:
            command += ["-i"]
        command += [
            "--network",
            "host",
            "-e",
            f"PGPASSWORD={params['password']}",
        ]
        if mount:
            command += ["-v", f"{mount}:/work", "-w", "/work"]
        command += [self.image] + tool_args
        self.command_log.append(" ".join(command))
        return command

    def _run(
        self,
        command: list[str],
        *,
        sql: str | None = None,
        timeout: int = 300,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        env = None
        if self.client_mode == "local":
            import os

            env = os.environ.copy()
            env["PGPASSWORD"] = str(self.params["password"])
        try:
            proc = subprocess.run(
                command,
                input=sql,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=env,
            )
        except subprocess.TimeoutExpired as exc:
            if check:
                raise PgError(f"command timed out after {timeout}s: {' '.join(command)}") from exc
            return subprocess.CompletedProcess(command, 124, exc.stdout or "", (exc.stderr or "") + "\nTIMEOUT")
        if check and proc.returncode != 0:
            raise PgError(
                f"command failed (exit {proc.returncode}): {' '.join(command)}\n"
                f"stdout: {proc.stdout[-4000:]}\nstderr: {proc.stderr[-4000:]}"
            )
        return proc

    def psql(
        self,
        sql: str,
        *,
        db: str | None = None,
        tuples_only: bool = True,
        timeout: int = 300,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        database = db or str(self.params["database"])
        args = [
            "psql",
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-h",
            str(self.params["host"]),
            "-p",
            str(self.params["port"]),
            "-U",
            str(self.params["user"]),
            "-d",
            database,
        ]
        if tuples_only:
            args += ["-A", "-t", "-F", "|"]
        args += ["-f", "-"]
        return self._run(self._base_command(args, stdin=True), sql=sql, timeout=timeout, check=check)

    def scalar(self, sql: str, *, db: str | None = None, timeout: int = 120) -> str:
        proc = self.psql(sql, db=db, tuples_only=True, timeout=timeout)
        lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        return lines[-1] if lines else ""

    def query_rows(self, sql: str, *, db: str | None = None, timeout: int = 300) -> list[list[str]]:
        proc = self.psql(sql, db=db, tuples_only=True, timeout=timeout)
        return [line.split("|") for line in proc.stdout.splitlines() if line != ""]

    def create_db(self, name: str) -> None:
        self.psql(f'CREATE DATABASE "{name}";', tuples_only=False)

    def drop_db(self, name: str) -> None:
        self.psql(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE);', tuples_only=False, check=False)

    def logical_dump(self, db: str, host_path: Path) -> dict:
        import time

        directory = str(Path(host_path).parent)
        t0 = time.perf_counter()
        args = [
            "pg_dump",
            "-Fc",
            "--no-owner",
            "-h",
            str(self.params["host"]),
            "-p",
            str(self.params["port"]),
            "-U",
            str(self.params["user"]),
            "-d",
            db,
            "-f",
            "/work/" + Path(host_path).name,
        ]
        self._run(self._base_command(args, mount=directory), timeout=300)
        elapsed = time.perf_counter() - t0
        return {"host_path": str(host_path), "size_bytes": Path(host_path).stat().st_size, "time_s": elapsed}

    def logical_restore(self, db: str, host_path: Path) -> dict:
        import time

        directory = str(Path(host_path).parent)
        t0 = time.perf_counter()
        args = [
            "pg_restore",
            "--no-owner",
            "--exit-on-error",
            "-h",
            str(self.params["host"]),
            "-p",
            str(self.params["port"]),
            "-U",
            str(self.params["user"]),
            "-d",
            db,
            "/work/" + Path(host_path).name,
        ]
        proc = self._run(self._base_command(args, mount=directory), timeout=300, check=False)
        elapsed = time.perf_counter() - t0
        return {
            "time_s": elapsed,
            "returncode": proc.returncode,
            "stderr": proc.stderr[-2000:],
            "stdout": proc.stdout[-1000:],
        }

    def settings(self) -> list[tuple[str, str, str]]:
        names = [
            "archive_command",
            "archive_mode",
            "archive_timeout",
            "fsync",
            "server_version",
            "shared_buffers",
            "synchronous_commit",
            "timezone",
            "wal_level",
            "wal_segment_size",
        ]
        quoted = ", ".join("'" + name.replace("'", "''") + "'" for name in names)
        rows = self.query_rows(
            "SELECT name, setting, COALESCE(unit, '') FROM pg_settings "
            f"WHERE name IN ({quoted}) ORDER BY name;"
        )
        return [(r[0], r[1], r[2] if len(r) > 2 else "") for r in rows if len(r) >= 2]

    def version(self) -> str:
        return self.scalar("SELECT version();")

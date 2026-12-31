"""Pure helpers for LSN/WAL segment math, archive-gap validation and restore targets."""

from __future__ import annotations

import datetime as dt
import re
from pathlib import Path
from typing import Mapping

WAL_SEGMENT_SIZE = 16 * 1024 * 1024
XLOG_SEGMENTS_PER_ID = 256
WAL_SEGMENT_RE = re.compile(r"^[0-9A-Fa-f]{24}$")
LSN_RE = re.compile(r"^([0-9A-Fa-f]{1,8})/([0-9A-Fa-f]{1,8})$")


class InvalidLsnError(ValueError):
    """Raised when a PostgreSQL LSN string cannot be parsed."""


class RestoreTargetError(ValueError):
    """Raised when a restore target is invalid or out of the recoverable range."""


class ArchiveGapError(RuntimeError):
    """Raised when required WAL segments are missing or empty in the archive."""


def parse_lsn(value: str) -> int:
    if not isinstance(value, str):
        raise InvalidLsnError(f"invalid LSN: {value!r}")
    match = LSN_RE.match(value.strip())
    if not match:
        raise InvalidLsnError(f"invalid LSN: {value!r}")
    high = int(match.group(1), 16)
    low = int(match.group(2), 16)
    if high > 0xFFFFFFFF or low > 0xFFFFFFFF:
        raise InvalidLsnError(f"LSN out of 64-bit range: {value!r}")
    return (high << 32) | low


def format_lsn(lsn: int) -> str:
    if lsn < 0 or lsn > 0xFFFFFFFFFFFFFFFF:
        raise InvalidLsnError(f"LSN out of range: {lsn}")
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"


def segment_number_for_lsn(lsn: int, wal_segment_size: int = WAL_SEGMENT_SIZE) -> int:
    if lsn < 0:
        raise InvalidLsnError(f"LSN out of range: {lsn}")
    return lsn // wal_segment_size


def wal_segment_name(timeline: int, segment_number: int) -> str:
    if timeline < 0 or timeline > 0xFFFFFFFF:
        raise ValueError(f"invalid timeline: {timeline}")
    if segment_number < 0:
        raise ValueError(f"invalid WAL segment number: {segment_number}")
    log_id = segment_number // XLOG_SEGMENTS_PER_ID
    seg = segment_number % XLOG_SEGMENTS_PER_ID
    return f"{timeline:08X}{log_id:08X}{seg:08X}"


def parse_wal_segment_name(name: str) -> tuple[int, int]:
    if not WAL_SEGMENT_RE.match(name):
        raise ValueError(f"invalid WAL segment name: {name!r}")
    timeline = int(name[0:8], 16)
    log_id = int(name[8:16], 16)
    seg = int(name[16:24], 16)
    return timeline, log_id * XLOG_SEGMENTS_PER_ID + seg


def expected_wal_segments(
    start_lsn: int,
    end_lsn: int,
    wal_segment_size: int = WAL_SEGMENT_SIZE,
    timeline: int = 1,
) -> list[str]:
    if end_lsn < start_lsn:
        raise ValueError(
            f"end LSN {format_lsn(end_lsn)} is before start LSN {format_lsn(start_lsn)}"
        )
    if wal_segment_size <= 0:
        raise ValueError("wal_segment_size must be positive")
    first = segment_number_for_lsn(start_lsn, wal_segment_size)
    last = segment_number_for_lsn(end_lsn, wal_segment_size)
    if last - first > 1_000_000:
        raise ValueError("WAL segment range is unreasonably large")
    return [wal_segment_name(timeline, segno) for segno in range(first, last + 1)]


def parse_backup_label_start_lsn(text: str) -> tuple[int, str]:
    match = re.search(
        r"^START WAL LOCATION:\s+(\S+)\s+\(file\s+([0-9A-Fa-f]{24})\)\s*$",
        text,
        re.MULTILINE,
    )
    if not match:
        raise ValueError("backup_label does not contain START WAL LOCATION")
    lsn = parse_lsn(match.group(1))
    filename = match.group(2)
    timeline, segno = parse_wal_segment_name(filename)
    if segno != segment_number_for_lsn(lsn) or timeline != int(filename[0:8], 16):
        raise ValueError(
            f"backup_label LSN/file mismatch: {match.group(1)} vs {filename}"
        )
    return lsn, filename


def find_gaps_in_listing(
    sizes: Mapping[str, int], expected_segments: list[str]
) -> list[str]:
    gaps: list[str] = []
    for name in expected_segments:
        if sizes.get(name, 0) <= 0:
            gaps.append(name)
    return gaps


def find_archive_gaps(archive_dir: Path, expected_segments: list[str]) -> list[str]:
    sizes: dict[str, int] = {}
    for name in expected_segments:
        path = Path(archive_dir) / name
        if path.is_file():
            sizes[name] = path.stat().st_size
    return find_gaps_in_listing(sizes, expected_segments)


def assert_no_archive_gaps(
    archive_dir: Path, expected: list[str], label: str = "WAL archive"
) -> None:
    gaps = find_archive_gaps(archive_dir, expected)
    if gaps:
        raise ArchiveGapError(
            f"{label} gap detected in {archive_dir}: missing/empty segments "
            + ", ".join(gaps)
        )


def _parse_timestamp(value: str | dt.datetime) -> dt.datetime:
    if isinstance(value, dt.datetime):
        parsed = value
    else:
        if not isinstance(value, str) or not value.strip():
            raise RestoreTargetError(f"invalid recovery target timestamp: {value!r}")
        text = value.strip()
        if text.endswith("Z") or text.endswith("z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = dt.datetime.fromisoformat(text)
        except ValueError as exc:
            raise RestoreTargetError(
                f"invalid recovery target timestamp: {value!r}"
            ) from exc
    if parsed.tzinfo is None:
        raise RestoreTargetError(
            f"recovery target timestamp must include a UTC offset: {value!r}"
        )
    return parsed.astimezone(dt.timezone.utc)


def validate_restore_target(
    kind: str,
    value: str,
    backup_start_lsn: str | None = None,
    max_lsn: str | None = None,
    backup_start_time: str | dt.datetime | None = None,
    max_time: str | dt.datetime | None = None,
) -> str:
    """Validate a PITR target before starting recovery; returns a normalized value."""
    if kind == "lsn":
        try:
            target = parse_lsn(value)
        except InvalidLsnError as exc:
            raise RestoreTargetError(str(exc)) from exc
        if backup_start_lsn is None:
            raise RestoreTargetError("backup_start_lsn is required to validate LSN target")
        try:
            start = parse_lsn(backup_start_lsn)
        except InvalidLsnError as exc:
            raise RestoreTargetError(f"invalid backup start LSN: {backup_start_lsn!r}") from exc
        if target < start:
            raise RestoreTargetError(
                f"recovery target LSN {format_lsn(target)} is before backup start "
                f"LSN {format_lsn(start)}"
            )
        if max_lsn is not None:
            try:
                latest = parse_lsn(max_lsn)
            except InvalidLsnError as exc:
                raise RestoreTargetError(f"invalid maximum LSN: {max_lsn!r}") from exc
            if target > latest:
                raise RestoreTargetError(
                    f"recovery target LSN {format_lsn(target)} is after available "
                    f"WAL LSN {format_lsn(latest)}"
                )
        return format_lsn(target)
    if kind == "timestamp":
        target_time = _parse_timestamp(value)
        if backup_start_time is None:
            raise RestoreTargetError(
                "backup_start_time is required to validate timestamp target"
            )
        start_time = _parse_timestamp(backup_start_time)
        if target_time < start_time:
            raise RestoreTargetError(
                f"recovery target time {target_time.isoformat()} is before backup "
                f"start time {start_time.isoformat()}"
            )
        if max_time is not None:
            latest_time = _parse_timestamp(max_time)
            if target_time > latest_time:
                raise RestoreTargetError(
                    f"recovery target time {target_time.isoformat()} is after "
                    f"available WAL time {latest_time.isoformat()}"
                )
        if max_time is not None and start_time > _parse_timestamp(max_time):
            raise RestoreTargetError(
                "backup start time is after maximum available WAL time"
            )
        return target_time.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    raise RestoreTargetError(f"unsupported restore target kind: {kind!r}")


def restore_failed_as_expected(returncode: int, log_text: str) -> bool:
    if returncode == 0:
        return False
    lowered = (log_text or "").lower()
    signals = (
        "could not find",
        "no such file",
        "does not exist",
        "recovery ended before configured recovery target was reached",
        "fatal:",
        "error:",
    )
    return any(signal in lowered for signal in signals)


def sql_literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"

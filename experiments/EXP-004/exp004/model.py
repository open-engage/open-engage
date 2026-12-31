"""Pure storage-protocol, visibility and amplification model for EXP-004."""

from __future__ import annotations


class ProtocolError(RuntimeError):
    """Raised when a block/manifest protocol invariant is violated."""


def amplification(
    *,
    logical_uncompressed_input_bytes: int,
    bytes_read: int,
    bytes_written: int,
    wal_bytes: int,
) -> dict:
    if logical_uncompressed_input_bytes <= 0:
        raise ValueError("logical_uncompressed_input_bytes must be positive")
    for name, value in (
        ("bytes_read", bytes_read),
        ("bytes_written", bytes_written),
        ("wal_bytes", wal_bytes),
    ):
        if value < 0:
            raise ValueError(f"{name} must be non-negative")
    total_written = bytes_written + wal_bytes
    return {
        "read_amplification": bytes_read / logical_uncompressed_input_bytes,
        "write_amplification": total_written / logical_uncompressed_input_bytes,
        "bytes_total_written_with_wal": total_written,
    }


def visible_event_ids(blocks: dict, manifest: dict | None, log_rows: list[dict]) -> list[str]:
    """Resolve the visible logical event multiset for a manifest snapshot.

    ``blocks`` maps block_id to ``{"state": str, "event_ids": [id, ...]}``.
    ``manifest`` is None (no sealed window) or ``{"visible_blocks": [...],
    "cutoff": <comparable timestamp>}``. Blocks must exist and be ``ready``; log rows
    strictly below cutoff are hidden after sealing, rows at/above cutoff remain visible.
    """
    for block_id, block in blocks.items():
        state = block.get("state")
        if state not in ("building", "ready", "retiring", "deleted"):
            raise ProtocolError(f"unknown block state {state!r} for {block_id}")

    visible: list[str] = []
    if manifest is not None:
        refs = manifest.get("visible_blocks")
        if refs is None:
            raise ProtocolError("manifest missing visible_blocks")
        for block_id in refs:
            block = blocks.get(block_id)
            if block is None:
                raise ProtocolError(f"manifest references missing block {block_id}")
            if block.get("state") != "ready":
                raise ProtocolError(
                    f"manifest references block {block_id} in state {block.get('state')!r}"
                )
            visible.extend(block["event_ids"])
        cutoff = manifest.get("cutoff")
        if cutoff is None:
            raise ProtocolError("manifest missing cutoff")
        for row in log_rows:
            if row["occurred_at"] >= cutoff:
                visible.append(row["event_id"])
    else:
        for row in log_rows:
            visible.append(row["event_id"])
    return visible


def reconcile_ids(expected, actual) -> dict:
    expected_list = list(expected)
    actual_list = list(actual)
    expected_set = set(expected_list)
    seen: set = set()
    duplicates = []
    unexpected = []
    for item in actual_list:
        if item in seen:
            if item not in duplicates:
                duplicates.append(item)
        else:
            seen.add(item)
            if item not in expected_set:
                unexpected.append(item)
    missing = sorted(expected_set - seen)
    return {
        "ok": not missing and not unexpected and not duplicates,
        "missing": missing,
        "unexpected": sorted(unexpected),
        "duplicates": sorted(duplicates),
    }


def assert_cleanup_allowed(block_states, manifest_committed: bool) -> None:
    states = list(block_states)
    if not manifest_committed:
        raise ProtocolError("refusing source cleanup: manifest not committed")
    if not states:
        raise ProtocolError("refusing source cleanup: no ready blocks")
    bad = [s for s in states if s != "ready"]
    if bad:
        raise ProtocolError(f"refusing source cleanup: blocks not ready: {bad}")


def peak_ratios(*, peak_db_bytes: int, pre_db_bytes: int, steady_db_bytes: int) -> dict:
    if pre_db_bytes <= 0 or steady_db_bytes <= 0:
        raise ValueError("pre/steady database sizes must be positive")
    if peak_db_bytes < 0:
        raise ValueError("peak database size must be non-negative")
    return {
        "peak_vs_pre": peak_db_bytes / pre_db_bytes,
        "peak_vs_steady": peak_db_bytes / steady_db_bytes,
    }

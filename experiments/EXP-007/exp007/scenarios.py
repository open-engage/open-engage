"""Deterministic scenario-plan helpers for EXP-007 (no database access)."""

from __future__ import annotations

import random
from typing import Iterable


def commit_permutation(seed: int, count: int) -> list[int]:
    """Deterministic permutation of producer indexes 0..count-1 used as commit order."""
    order = list(range(count))
    random.Random(seed).shuffle(order)
    return order


def detect_skipped(committed: Iterable, processed: Iterable) -> list:
    """Committed work not present in processed, sorted deterministically."""
    committed_set = set(committed)
    processed_set = set(processed)
    return sorted(committed_set - processed_set, key=str)

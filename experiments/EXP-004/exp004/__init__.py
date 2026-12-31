"""EXP-004 harness package: WAL/storage/amplification measurement.

Reuses the deterministic fixture and codecs from ``experiments/EXP-002`` rather than
duplicating them; the EXP-002 directory is added to ``sys.path`` here.
"""

import sys
from pathlib import Path

_EXP002 = Path(__file__).resolve().parents[2] / "EXP-002"
if str(_EXP002) not in sys.path:
    sys.path.append(str(_EXP002))

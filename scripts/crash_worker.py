#!/usr/bin/env python3
"""Chaos tool: run the pipeline in this process and SIGKILL it at a chosen point.

The implementation lives in :mod:`dip.chaos` so that ``python -m dip.chaos`` works from
an installed wheel as well as from this checkout. This wrapper exists for callers that
prefer a script path (the recovery demo, the recovery tests and CI do).

    python scripts/crash_worker.py --db warehouse.db --source-dir data/raw \\
        --entity orders --batch 2 --point mid-write
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
if SRC.is_dir():
    sys.path.insert(0, str(SRC))

from dip.chaos import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

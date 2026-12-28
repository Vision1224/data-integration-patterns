#!/usr/bin/env python3
"""Post-install check used by CI: the wheel really is dependency free.

    python scripts/check_install.py

Runs against whatever ``dip`` is importable, so in CI it runs from inside the clean
virtual environment that installed the wheel. Exits ``1`` with a message rather than a
traceback, so a failure is readable in the log.
"""

from __future__ import annotations

import importlib.metadata
import pathlib
import sys

DISTRIBUTION = "dip-etl"


def main() -> int:
    import dip

    location = pathlib.Path(dip.__file__).resolve()
    print(f"dip {dip.__version__} imported from {location}")
    if not location.is_file():
        print("error: the package file is missing", file=sys.stderr)
        return 1

    try:
        requirements = importlib.metadata.requires(DISTRIBUTION) or []
    except importlib.metadata.PackageNotFoundError:
        print(f"error: distribution {DISTRIBUTION!r} is not installed", file=sys.stderr)
        return 1

    runtime = [item for item in requirements if "extra ==" not in item]
    if runtime:
        print(f"error: runtime dependencies declared: {runtime}", file=sys.stderr)
        return 1

    console = pathlib.Path(sys.executable).with_name("dip")
    print(f"console script {'present' if console.exists() else 'built into this interpreter'}")
    print("no runtime dependencies declared")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

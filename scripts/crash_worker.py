#!/usr/bin/env python3
"""Chaos tool: run the pipeline in this process and SIGKILL it at a chosen point.

``SIGKILL`` cannot be caught, so no cleanup runs: no rollback hook, no ``finally``,
no connection close. Whatever SQLite has on disk is exactly what a power loss or an
``OOM`` kill would leave. That makes this the honest way to prove the recovery
behaviour - an injected exception would exercise the ``except`` path instead.

Usage::

    python scripts/crash_worker.py --db warehouse.db --source-dir data/raw \\
        --entity orders --batch 2 --point mid-write

``--point``:
    batch-start   die after the batch is opened, before any write
    mid-write     die with the whole batch written but not committed  (default)
    after-commit  die with the batch committed, before the next one starts
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dip.pipeline import Hooks, Pipeline, PipelineConfig  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", required=True)
    parser.add_argument("--source-dir", required=True)
    parser.add_argument("--pipeline", default="sales")
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--entity", default="orders")
    parser.add_argument("--batch", type=int, default=1, help="zero-based batch index within the entity")
    parser.add_argument(
        "--point", choices=("batch-start", "mid-write", "after-commit"), default="mid-write"
    )
    parser.add_argument(
        "--lease-seconds",
        type=int,
        default=0,
        help="lease TTL for this run; 0 models a restart after the TTL already elapsed",
    )
    args = parser.parse_args(argv)

    def die(*_args) -> None:
        os.kill(os.getpid(), signal.SIGKILL)

    def at_target(hook):
        def wrapper(entity: str, seq: int, count: int) -> None:
            if entity == args.entity and seq == args.batch:
                hook(entity, seq, count)

        return wrapper

    hooks = Hooks(
        on_batch_start=at_target(die) if args.point == "batch-start" else None,
        on_batch_written=at_target(die) if args.point == "mid-write" else None,
        on_batch_commit=at_target(die) if args.point == "after-commit" else None,
    )
    config = PipelineConfig(
        db_path=args.db,
        source_dir=args.source_dir,
        pipeline=args.pipeline,
        batch_size=args.batch_size,
        lease_seconds=args.lease_seconds,
    )
    with Pipeline(config, hooks=hooks) as pipeline:
        pipeline.run()
    print("completed without being killed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

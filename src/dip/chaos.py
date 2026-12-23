"""Failure injection: kill the pipeline at a chosen point.

    python -m dip.chaos --db warehouse.db --source-dir data/raw \\
        --entity orders --batch 2 --point mid-write

``SIGKILL`` cannot be caught, so no cleanup runs: no ``except``, no ``finally``, no
connection close. What SQLite leaves on disk is exactly what a power loss or an OOM
kill would leave, which is why the recovery evidence comes from this tool and not from
a raised exception. An injected exception would exercise the error path instead of the
crash path.

This lives inside the package, rather than only in ``scripts/``, so the demonstration
also works from an installed wheel: ``python -m dip.chaos`` needs nothing but the
package itself.

``--point``:

``batch-start``   die after the batch is opened, before any write
``mid-write``     die with the whole batch written but not committed   (default)
``after-commit``  die with the batch committed, before the next one starts
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
from typing import NoReturn

from .pipeline import Hooks, Pipeline, PipelineConfig

POINTS = ("batch-start", "mid-write", "after-commit")


def die() -> NoReturn:
    """Terminate this process without unwinding anything."""
    if hasattr(signal, "SIGKILL"):
        os.kill(os.getpid(), signal.SIGKILL)
    os._exit(137)  # pragma: no cover - POSIX takes the SIGKILL branch above


def hooks_for(point: str, entity: str, batch: int) -> Hooks:
    """Hooks that kill the process at ``point`` while ``entity`` processes ``batch``."""
    if point not in POINTS:
        raise ValueError(f"unknown point {point!r}: choose from {', '.join(POINTS)}")

    def at_target(trigger) -> object:
        def wrapper(name: str, seq: int, count: int) -> None:
            if name == entity and seq == batch:
                trigger(name, seq, count)

        return wrapper

    def trigger(*_args) -> None:
        die()

    return Hooks(
        on_batch_start=at_target(trigger) if point == "batch-start" else None,
        on_batch_written=at_target(trigger) if point == "mid-write" else None,
        on_batch_commit=at_target(trigger) if point == "after-commit" else None,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m dip.chaos",
        description="Run the pipeline and SIGKILL it at a chosen point.",
    )
    parser.add_argument("--db", required=True)
    parser.add_argument("--source-dir", required=True)
    parser.add_argument("--pipeline", default="sales")
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--entity", default="orders")
    parser.add_argument("--batch", type=int, default=1, help="zero-based batch index within the entity")
    parser.add_argument("--point", choices=POINTS, default="mid-write")
    parser.add_argument(
        "--lease-seconds",
        type=int,
        default=0,
        help="lease TTL for this run; 0 models a restart after the TTL already elapsed",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = PipelineConfig(
        db_path=args.db,
        source_dir=args.source_dir,
        pipeline=args.pipeline,
        batch_size=args.batch_size,
        lease_seconds=args.lease_seconds,
    )
    hooks = hooks_for(args.point, args.entity, args.batch)
    with Pipeline(config, hooks=hooks) as pipeline:
        pipeline.run()
    print("completed without being killed")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv[1:]))

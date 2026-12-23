#!/usr/bin/env python3
"""Interrupted and repeated execution: prove that recovery is correct.

    python examples/crash_recovery.py

The script runs a child process, kills it with ``SIGKILL`` while a batch is half
written, then finishes the load in a new process. It prints the state after each
step so the recovery can be read off the output:

  1. a hard kill mid-batch rolls back the open transaction and keeps the batches that
     already committed,
  2. the retry continues from the last committed batch,
  3. a further run finds nothing to do,
  4. every source key exists exactly once.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if SRC.is_dir() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))  # source checkout; an installed package needs nothing

from dip import db, synth, verify  # noqa: E402
from dip.pipeline import Pipeline, PipelineConfig  # noqa: E402

WORKDIR = ROOT / ".demo" / "recovery"


def child_env() -> dict[str, str]:
    """The source tree on ``PYTHONPATH`` when running from a checkout."""
    env = os.environ.copy()
    if SRC.is_dir():
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{SRC}{os.pathsep}{existing}" if existing else str(SRC)
    return env


def state(db_path: Path) -> dict[str, int]:
    conn = db.connect(db_path)
    try:
        return {
            "customers": conn.execute("SELECT COUNT(*) FROM customers").fetchone()[0],
            "orders": conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            "batches": conn.execute("SELECT COUNT(*) FROM etl_batch").fetchone()[0],
            "landing": conn.execute("SELECT COUNT(*) FROM etl_landing").fetchone()[0],
            "open_quarantine": conn.execute(
                "SELECT COUNT(*) FROM etl_quarantine WHERE status = 'open'"
            ).fetchone()[0],
        }
    finally:
        conn.close()


def checkpoints(db_path: Path) -> dict[str, str]:
    conn = db.connect(db_path)
    try:
        return {
            row["entity"]: f"{row['watermark_ts'] or '-'} @ {row['watermark_key'] or '-'}"
            for row in conn.execute(
                "SELECT entity, watermark_ts, watermark_key FROM etl_checkpoint ORDER BY entity"
            )
        }
    finally:
        conn.close()


def run_pipeline(db_path: Path, source_dir: Path) -> None:
    config = PipelineConfig(db_path=db_path, source_dir=source_dir, batch_size=25)
    with Pipeline(config) as pipeline:
        result = pipeline.run()
    print(
        f"   extracted {result.stats.extracted:>4}  loaded {result.stats.loaded:>4}  "
        f"quarantined {result.stats.quarantined:>3}  skipped {result.stats.skipped:>4}"
    )


def crash(db_path: Path, source_dir: Path, point: str) -> int:
    completed = subprocess.run(
        [
            sys.executable, "-m", "dip.chaos",
            "--db", str(db_path),
            "--source-dir", str(source_dir),
            "--entity", "orders",
            "--batch", "2",
            "--batch-size", "25",
            "--point", point,
        ],
        capture_output=True,
        text=True,
        timeout=120,
        env=child_env(),
    )
    return completed.returncode


def main() -> int:
    if WORKDIR.exists():
        shutil.rmtree(WORKDIR)
    source_dir = WORKDIR / "raw"
    db_path = WORKDIR / "warehouse.db"

    print("1. prepare feed version 1")
    counts = synth.generate(source_dir, seed=42, version=1)
    print(f"   {counts['customers']} customer rows, {counts['orders']} order rows")

    print("\n2. kill the process with SIGKILL mid-batch")
    returncode = crash(db_path, source_dir, "mid-write")
    print(f"   child exit code {returncode} (negative = killed by signal {-returncode})")
    after_crash = state(db_path)
    print(f"   committed: {after_crash}")
    print(f"   checkpoints: {checkpoints(db_path)}")

    print("\n3. recover with a normal run")
    run_pipeline(db_path, source_dir)
    after_recovery = state(db_path)
    print(f"   state: {after_recovery}")

    print("\n4. run again (nothing to do)")
    run_pipeline(db_path, source_dir)
    after_repeat = state(db_path)
    print(f"   state: {after_repeat}")

    print("\n5. integrity")
    conn = db.connect(db_path)
    try:
        duplicates = conn.execute(
            "SELECT COUNT(*) FROM (SELECT order_id FROM orders GROUP BY order_id HAVING COUNT(*) > 1)"
        ).fetchone()[0]
        orphans = conn.execute(
            "SELECT COUNT(*) FROM orders o LEFT JOIN customers c "
            "ON c.customer_id = o.customer_id WHERE c.customer_id IS NULL"
        ).fetchone()[0]
        report = verify.report(conn)
        runs = [
            (row["status"], row["batches"])
            for row in conn.execute("SELECT status, batches FROM etl_run ORDER BY started_at, rowid")
        ]
    finally:
        conn.close()

    print(f"   duplicate order keys: {duplicates}")
    print(f"   orders without a customer: {orphans}")
    print(f"   run history: {runs}")
    print("   " + ("VERIFIED" if report["ok"] else f"FAILED: {report['failures']}"))

    stable = after_recovery == after_repeat
    print(f"   repeated execution changed nothing: {stable}")
    return 0 if report["ok"] and duplicates == 0 and stable else 1


if __name__ == "__main__":
    raise SystemExit(main())

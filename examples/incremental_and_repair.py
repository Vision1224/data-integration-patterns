#!/usr/bin/env python3
"""Incremental load and the quarantine repair loop.

    python examples/incremental_and_repair.py

Story:
  * version 1 of the feed contains an order for a customer that does not exist yet.
    The order is quarantined, not dropped and not loaded.
  * version 2 delivers that customer plus a set of updates.
  * the incremental run picks up only the delta.
  * replaying the quarantine promotes the order that is now valid.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if SRC.is_dir() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))  # source checkout; an installed package needs nothing

from dip import db, quarantine, repair, synth, verify  # noqa: E402
from dip.pipeline import Pipeline, PipelineConfig  # noqa: E402

WORKDIR = ROOT / ".demo" / "incremental"


def run(db_path: Path, source_dir: Path, **overrides) -> dict[str, dict[str, int]]:
    config = PipelineConfig(db_path=db_path, source_dir=source_dir, batch_size=50, **overrides)
    with Pipeline(config) as pipeline:
        result = pipeline.run()
    print(
        f"   extracted {result.stats.extracted:>4}  loaded {result.stats.loaded:>4}  "
        f"quarantined {result.stats.quarantined:>3}  skipped {result.stats.skipped:>4}"
    )
    return result.entities


def main() -> int:
    if WORKDIR.exists():
        shutil.rmtree(WORKDIR)
    source_dir = WORKDIR / "raw"
    db_path = WORKDIR / "warehouse.db"

    print("1. load feed version 1")
    synth.generate(source_dir, seed=42, version=1)
    run(db_path, source_dir)

    conn = db.connect(db_path)
    try:
        orphan = conn.execute(
            "SELECT quarantine_id, natural_key, error_codes FROM etl_quarantine "
            "WHERE natural_key = 'O00012'"
        ).fetchone()
        print(f"   order O00012 is quarantined: {orphan['error_codes']}")
        print(
            "   orders in the warehouse: "
            f"{conn.execute('SELECT COUNT(*) FROM orders').fetchone()[0]}"
        )
    finally:
        conn.close()

    print("\n2. re-run with no source change (idempotent)")
    run(db_path, source_dir)

    print("\n3. deliver feed version 2 (updates, soft deletes, new rows, the missing customer)")
    synth.generate(source_dir, seed=42, version=2)
    entities = run(db_path, source_dir)
    print(f"   customers extracted this run: {entities['customers']['extracted']}")
    print(f"   orders    extracted this run: {entities['orders']['extracted']}")

    print("\n4. replay the quarantine")
    conn = db.connect(db_path)
    try:
        summary = repair.replay(conn, "sales")
        print(f"   orders: {summary['orders']}")
        repaired = conn.execute(
            "SELECT COUNT(*) FROM orders WHERE order_id = 'O00012'"
        ).fetchone()[0]
        still_open = quarantine.counts(conn, "sales").get("open", 0)
        print(f"   O00012 now in the warehouse: {bool(repaired)}")
        print(f"   records still quarantined:   {still_open} (genuinely bad data)")
        report = verify.report(conn)
    finally:
        conn.close()

    print("\n5. verify")
    print("   " + ("VERIFIED" if report["ok"] else f"FAILED: {report['failures']}"))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Smallest complete run: generate a feed, load it, look at the result, verify it.

    python examples/quickstart.py

Everything is written under ``.demo/quickstart`` so the repository stays clean.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if SRC.is_dir() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))  # source checkout; an installed package needs nothing

from dip import db, load, quarantine, synth, verify  # noqa: E402
from dip.pipeline import Pipeline, PipelineConfig  # noqa: E402

WORKDIR = ROOT / ".demo" / "quickstart"


def main() -> int:
    if WORKDIR.exists():
        shutil.rmtree(WORKDIR)
    source_dir = WORKDIR / "raw"
    db_path = WORKDIR / "warehouse.db"

    print("1. generate a deterministic feed")
    counts = synth.generate(source_dir, seed=42, version=1)
    print(f"   {counts['customers']} customer rows, {counts['orders']} order rows\n")

    print("2. run the pipeline")
    config = PipelineConfig(db_path=db_path, source_dir=source_dir, batch_size=50)
    with Pipeline(config) as pipeline:
        result = pipeline.run()
    stats = result.stats
    print(
        f"   extracted {stats.extracted}: loaded {stats.loaded}, "
        f"quarantined {stats.quarantined}, skipped {stats.skipped}\n"
    )

    print("3. what landed in the warehouse")
    conn = db.connect(db_path)
    try:
        for entity in ("customers", "orders"):
            print(f"   {entity:<10} {load.load_count(conn, entity):>4} rows")

        print("\n4. what was rejected, and why")
        for entry in quarantine.all_entries(conn, "sales", status="open", limit=5):
            print(f"   {entry.entity:<10} {entry.natural_key:<8} {','.join(entry.error_codes)}")
        print(f"   ({len(quarantine.all_entries(conn, 'sales', status='open', limit=100))} rejected records in total)")

        print("\n5. verify the warehouse")
        report = verify.report(conn)
    finally:
        conn.close()

    for check in report["checks"]:
        if not check["ok"] or check["name"].startswith(("landing", "every_source")):
            mark = "PASS" if check["ok"] else "FAIL"
            print(f"   [{mark}] {check['name']}: {check['detail']}")

    print("\n   " + ("VERIFIED" if report["ok"] else "FAILED"))
    print(f"\nartifacts: {db_path.relative_to(ROOT)}")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

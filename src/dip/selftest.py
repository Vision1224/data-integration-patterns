"""Installation self-check: ``dip selftest``.

Everything the release claims, exercised against a throwaway directory by the code
that is actually installed: a seeded feed, two runs, a verified warehouse, a source
reconciliation, a snapshot, a restore and a resume from the restored copy.

It answers the question an installation check has to answer - "does *this* installed
package work?" - and refuses to answer it with a green tick it did not earn. Nothing is
assumed about the working directory, no network is used, and every step reports the
numbers it saw.

The hard-kill evidence is not here. A ``SIGKILL`` needs a second process, and the
library does not spawn processes; that demonstration lives in
``examples/release_demo.py`` and in ``tests/test_recovery.py``, where a real signal is
delivered. This check proves installation, idempotent restart and restore-based
recovery, and points at the demo for the rest.
"""

from __future__ import annotations

import os
import platform
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

from . import __version__, backup, db, reconcile, synth, verify
from .pipeline import Pipeline, PipelineConfig

UNIQUE_SQL = {
    "customers": "SELECT COUNT(*) - COUNT(DISTINCT customer_id) FROM customers",
    "orders": "SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM orders",
}

TABLE_COUNTS_SQL = (
    "SELECT (SELECT COUNT(*) FROM customers) AS customers, "
    "(SELECT COUNT(*) FROM orders) AS orders, "
    "(SELECT COUNT(*) FROM etl_batch) AS batches, "
    "(SELECT COUNT(*) FROM etl_landing) AS landing, "
    "(SELECT COUNT(*) FROM etl_quarantine) AS quarantine"
)


def run(
    workdir: str | Path | None = None,
    seed: int = 42,
    batch_size: int = 25,
    pipeline: str = "selftest",
) -> dict[str, object]:
    started = time.monotonic()
    temporary = workdir is None
    if workdir is not None:
        # The test writes and replaces these names, so none may already be there.
        for name in ("warehouse.db", "restored.db", "backup", "raw", "raw-copy"):
            if os.path.lexists(Path(workdir) / name):
                raise ValueError(
                    f"{workdir} already holds {name}: give --workdir a new or empty directory"
                )
    root = Path(workdir) if workdir is not None else Path(tempfile.mkdtemp(prefix="dip-selftest-"))

    checks: list[dict[str, object]] = []
    evidence: dict[str, object] = {}

    def record(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    record(
        "runtime",
        sys.version_info >= (3, 11),
        f"python {platform.python_version()} at {sys.executable}, "
        f"sqlite {sqlite3.sqlite_version}, dip {__version__} from {Path(__file__).parent}",
    )
    try:
        root.mkdir(parents=True, exist_ok=True)
        _exercise(root, seed, batch_size, pipeline, record, evidence)
    except Exception as exc:  # noqa: BLE001 - a failed step is evidence, not a traceback
        record("completed", False, f"{type(exc).__name__}: {exc}")

    released = False
    if temporary:
        shutil.rmtree(root, ignore_errors=True)
        released = True

    failed = [check["name"] for check in checks if not check["ok"]]
    return {
        "ok": not failed,
        "checks": checks,
        "failures": failed,
        "evidence": evidence,
        "workdir": str(root),
        "workdir_removed": released,
        "duration_seconds": round(time.monotonic() - started, 3),
    }


def _exercise(root: Path, seed: int, batch_size: int, pipeline: str, record, evidence) -> None:
    feed = root / "raw"
    first_feed = root / "raw-copy"
    db_path = root / "warehouse.db"
    restored_path = root / "restored.db"
    backup_dir = root / "backup"

    counts = synth.generate(feed, seed=seed, version=1)
    synth.generate(first_feed, seed=seed, version=1)
    identical = all(
        (feed / name).read_bytes() == (first_feed / name).read_bytes()
        for name in ("crm_customers.csv", "web_orders.csv")
    )
    record(
        "deterministic_feed",
        identical,
        f"seed {seed} produced byte-identical feeds twice "
        f"({counts['customers']} customers, {counts['orders']} orders)",
    )

    first = _run(db_path, feed, pipeline, batch_size)
    record(
        "first_run",
        first["loaded"] > 0 and first["quarantined"] > 0,
        f"loaded {first['loaded']} quarantined {first['quarantined']} batches {first['batches']}",
    )
    record(
        "rows_accounted",
        first["extracted"] == first["loaded"] + first["quarantined"] + first["skipped"],
        f"{first['extracted']} extracted = {first['loaded']} loaded + "
        f"{first['quarantined']} quarantined + {first['skipped']} skipped",
    )
    evidence["first_run"] = first

    before = _table_counts(db_path)
    second = _run(db_path, feed, pipeline, batch_size)
    after = _table_counts(db_path)
    record(
        "repeat_run_is_idempotent",
        second["extracted"] == 0 and before == after,
        f"second run extracted {second['extracted']}, warehouse changed: {before != after}",
    )
    evidence["repeat_run"] = second

    report = _verify(db_path)
    record(
        "warehouse_verified",
        report["ok"],
        "VERIFIED" if report["ok"] else f"FAILED: {', '.join(report['failures'])}",
    )

    reconciliation = _reconcile(db_path, feed, pipeline)
    record(
        "source_reconciled",
        reconciliation["ok"],
        "RECONCILED" if reconciliation["ok"] else f"FAILED: {', '.join(reconciliation['failures'])}",
    )
    evidence["entities"] = reconciliation["entities"]

    manifest = backup.create(db_path, backup_dir, label="dip selftest")
    inspection = backup.inspect(backup_dir)
    record(
        "backup_verified",
        inspection["ok"] and manifest["integrity"]["integrity_check"] == "ok",
        f"sha256 {str(manifest['database']['sha256'])[:16]}..., "
        f"{manifest['database']['size']} bytes, counts {manifest['counts']}",
    )
    evidence["backup"] = manifest

    restored = backup.restore(backup_dir, restored_path)
    record(
        "restore_verified",
        restored["ok"],
        f"restored {restored_path.name} from the snapshot: "
        f"{'VERIFIED' if restored['ok'] else ', '.join(restored['failures'])}",
    )
    restored_reconciliation = _reconcile(restored_path, feed, pipeline)
    record(
        "restored_copy_reconciled",
        restored_reconciliation["ok"] and _table_counts(restored_path) == after,
        "the restored copy matches the live warehouse and reconciles with the feed",
    )
    evidence["restore"] = restored

    resumed = _run(restored_path, feed, pipeline, batch_size)
    resumed_counts = _table_counts(restored_path)
    record(
        "resume_from_restored",
        resumed["extracted"] == 0 and resumed_counts == after and _verify(restored_path)["ok"],
        f"run on the restored copy extracted {resumed['extracted']} rows and wrote nothing new",
    )

    duplicates = _duplicate_keys(restored_path)
    record(
        "no_duplicate_keys",
        not any(duplicates.values()),
        f"duplicate natural keys: {duplicates}",
    )
    evidence["final_counts"] = resumed_counts


def _run(db_path: Path, feed: Path, pipeline: str, batch_size: int) -> dict[str, int]:
    config = PipelineConfig(
        db_path=db_path, source_dir=feed, pipeline=pipeline, batch_size=batch_size
    )
    with Pipeline(config) as runner:
        result = runner.run()
    return {
        "extracted": result.stats.extracted,
        "loaded": result.stats.loaded,
        "quarantined": result.stats.quarantined,
        "skipped": result.stats.skipped,
        "batches": result.batches,
    }


def _verify(db_path: Path) -> dict[str, object]:
    conn = db.connect(db_path)
    try:
        return verify.report(conn)
    finally:
        conn.close()


def _reconcile(db_path: Path, feed: Path, pipeline: str) -> dict[str, object]:
    conn = db.connect(db_path)
    try:
        return reconcile.reconcile(conn, feed, pipeline)
    finally:
        conn.close()


def _duplicate_keys(db_path: Path) -> dict[str, int]:
    conn = db.connect(db_path)
    try:
        return {entity: int(conn.execute(UNIQUE_SQL[entity]).fetchone()[0]) for entity in UNIQUE_SQL}
    finally:
        conn.close()


def _table_counts(db_path: Path) -> dict[str, int]:
    conn = db.connect(db_path)
    try:
        row = conn.execute(TABLE_COUNTS_SQL).fetchone()
        return {key: row[key] for key in row.keys()}
    finally:
        conn.close()


def report_text(result: dict[str, object]) -> str:
    lines = [f"dip {__version__} self test"]
    for check in result["checks"]:
        mark = "PASS" if check["ok"] else "FAIL"
        lines.append(f"[{mark}] {str(check['name']):<28} {check['detail']}")
    lines.append("")
    if result["ok"]:
        lines.append(
            f"SELFTEST PASSED: {len(result['checks'])} checks in {result['duration_seconds']}s"
        )
    else:
        lines.append(f"SELFTEST FAILED: {', '.join(result['failures'])}")
    if not result["workdir_removed"]:
        lines.append(f"artifacts kept in {result['workdir']}")
    return "\n".join(lines)

"""Recovery from a hard process death.

These tests do not simulate a crash - they cause one. A child process is killed with
``SIGKILL``, so no Python cleanup runs at all, and the parent then verifies that the
warehouse is consistent and that a retry converges to the exact expected state.

The child runs with a zero-second lease, which models an operator restarting the
pipeline after the lease TTL has elapsed. The "a live lease blocks a second run" case
is covered in ``test_pipeline.py``.
"""

from __future__ import annotations

import subprocess
import sys

from conftest import ROOT, Warehouse
from dip import verify

CRASH_WORKER = ROOT / "scripts" / "crash_worker.py"
V1_CUSTOMERS_LOADED = 116
V1_ORDERS_LOADED = 294


def crash(warehouse: Warehouse, point: str = "mid-write", entity: str = "orders", batch: int = 1,
          batch_size: int = 25) -> subprocess.CompletedProcess:
    command = [
        sys.executable,
        str(CRASH_WORKER),
        "--db", str(warehouse.db_path),
        "--source-dir", str(warehouse.source_dir),
        "--entity", entity,
        "--batch", str(batch),
        "--batch-size", str(batch_size),
        "--point", point,
    ]
    return subprocess.run(command, capture_output=True, text=True, timeout=120)


def assert_verified(warehouse: Warehouse) -> None:
    conn = warehouse.connect()
    try:
        report = verify.report(conn)
    finally:
        conn.close()
    assert report["ok"], report["failures"]


def committed(warehouse: Warehouse, entity: str) -> tuple[int, int]:
    """(rows seen, rows loaded) across the batches that actually committed."""
    row = warehouse.rows(
        "SELECT COALESCE(SUM(row_count), 0) AS seen, COALESCE(SUM(loaded), 0) AS loaded "
        "FROM etl_batch WHERE entity = ?",
        (entity,),
    )[0]
    return int(row["seen"]), int(row["loaded"])


def test_a_sigkill_mid_batch_leaves_no_partial_batch(warehouse) -> None:
    warehouse.generate(version=1)
    result = crash(warehouse, point="mid-write", entity="orders", batch=1)

    assert result.returncode == -9, f"expected SIGKILL, got {result.returncode}: {result.stderr}"

    seen, loaded = committed(warehouse, "orders")
    assert seen == 25, "only the batch that committed before the kill is recorded"
    assert warehouse.count("SELECT COUNT(*) FROM orders") == loaded
    assert warehouse.count("SELECT COUNT(*) FROM etl_landing WHERE entity = 'orders'") == 25

    conn = warehouse.connect()
    try:
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
    finally:
        conn.close()
    assert integrity == "ok", "SQLite recovered its journal on the next open"


def test_the_retry_after_a_sigkill_completes_without_duplicates(warehouse) -> None:
    warehouse.generate(version=1)
    crash(warehouse, point="mid-write", entity="orders", batch=1)

    result = warehouse.run(batch_size=25)
    assert result.status == "succeeded"
    assert warehouse.count("SELECT COUNT(*) FROM customers") == V1_CUSTOMERS_LOADED
    assert warehouse.count("SELECT COUNT(*) FROM orders") == V1_ORDERS_LOADED
    assert warehouse.count(
        "SELECT COUNT(*) FROM (SELECT order_id FROM orders GROUP BY order_id HAVING COUNT(*) > 1)"
    ) == 0
    assert_verified(warehouse)


def test_a_kill_after_commit_is_not_reapplied(warehouse) -> None:
    warehouse.generate(version=1)
    result = crash(warehouse, point="after-commit", entity="orders", batch=1)
    assert result.returncode == -9

    seen_before, loaded_before = committed(warehouse, "orders")
    assert seen_before == 50, "both batches committed before the process died"

    warehouse.run(batch_size=25)
    assert warehouse.count("SELECT COUNT(*) FROM orders") == V1_ORDERS_LOADED
    seen_after, _ = committed(warehouse, "orders")
    assert seen_after == 301, "each order row was consumed exactly once"
    assert_verified(warehouse)


def test_a_kill_before_the_first_batch_aborts_the_run_cleanly(warehouse) -> None:
    warehouse.generate(version=1)
    result = crash(warehouse, point="batch-start", entity="customers", batch=0)
    assert result.returncode == -9
    assert warehouse.count("SELECT COUNT(*) FROM customers") == 0

    warehouse.run(batch_size=25)

    runs = warehouse.rows("SELECT status, error FROM etl_run ORDER BY started_at, rowid")
    assert [run["status"] for run in runs] == ["aborted", "succeeded"]
    assert "orphaned" in runs[0]["error"]
    assert warehouse.count("SELECT COUNT(*) FROM customers") == V1_CUSTOMERS_LOADED
    assert_verified(warehouse)


def test_repeated_kills_still_converge(warehouse) -> None:
    """Three separate crashes at three different points, then one clean run."""
    warehouse.generate(version=1)

    assert crash(warehouse, point="batch-start", entity="customers", batch=1).returncode == -9
    assert crash(warehouse, point="mid-write", entity="customers", batch=2).returncode == -9
    assert crash(warehouse, point="after-commit", entity="orders", batch=0).returncode == -9

    result = warehouse.run(batch_size=25)
    assert result.status == "succeeded"
    assert warehouse.count("SELECT COUNT(*) FROM customers") == V1_CUSTOMERS_LOADED
    assert warehouse.count("SELECT COUNT(*) FROM orders") == V1_ORDERS_LOADED
    assert_verified(warehouse)

    again = warehouse.run(batch_size=25)
    assert again.stats.extracted == 0


def test_the_run_record_reports_only_committed_work(warehouse) -> None:
    warehouse.generate(version=1)
    crash(warehouse, point="mid-write", entity="orders", batch=1)

    dead = warehouse.rows("SELECT * FROM etl_run ORDER BY started_at, rowid")[0]
    ledger = warehouse.rows(
        "SELECT COUNT(*) AS batches, COALESCE(SUM(loaded), 0) AS loaded "
        "FROM etl_batch WHERE run_id = ?",
        (dead["run_id"],),
    )[0]
    assert dead["rows_loaded"] == ledger["loaded"], "counters match the batches that committed"
    assert dead["batches"] == ledger["batches"]
    assert ledger["batches"] == 6, "5 customer batches plus 1 order batch"

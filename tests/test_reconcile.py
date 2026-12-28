"""Reconciliation must fail when the warehouse and the source disagree.

``verify`` compares the warehouse with itself; these tests change what only the source
knows - a value in a curated table, a checkpoint position, a missing landing row - and
require ``reconcile`` to notice. Several of them also assert that ``verify`` still says
``VERIFIED``, which is the point of having a second, source-facing check.
"""

from __future__ import annotations

import csv
import json

import pytest

from conftest import customer_row, order_row, write_feed
from dip import db, load, reconcile, validate, verify
from dip.entities import BY_NAME, CUSTOMERS


def reconcile_warehouse(warehouse) -> dict:
    conn = warehouse.connect()
    try:
        return reconcile.reconcile(conn, warehouse.source_dir)
    finally:
        conn.close()


def check(result: dict, name: str) -> dict:
    for entry in result["checks"]:
        if entry["name"] == name:
            return entry
    raise AssertionError(f"{name} not reported: {[c['name'] for c in result['checks']]}")


def test_a_complete_load_reconciles_with_the_source(loaded) -> None:
    result = reconcile_warehouse(loaded)

    assert result["ok"], result["failures"]
    assert result["failures"] == []
    names = {entry["name"] for entry in result["checks"]}
    assert {
        "source_keys_accounted_customers",
        "source_keys_accounted_orders",
        "no_phantom_keys_customers",
        "landed_keys_within_feed_orders",
        "ledger_matches_landing_customers",
        "ledger_balanced_orders",
        "checkpoint_within_feed_customers",
        "checkpoint_covers_landed_orders",
        "projection_matches_warehouse_customers",
        "projection_matches_warehouse_orders",
        "backlog_customers",
    } <= names

    customers = result["entities"]["customers"]
    assert customers["source_rows"] == 121
    assert customers["curated_rows"] == 116
    assert customers["quarantined_keys"] == 4
    assert customers["backlog_rows"] == 0


def test_a_tampered_value_is_caught_even_though_verify_passes(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE orders SET amount_minor = amount_minor + 1 WHERE order_id = 'O00001'")
        assert verify.report(conn)["ok"], "the ledger and the landing zone still agree"
        result = reconcile.reconcile(conn, loaded.source_dir)
    finally:
        conn.close()

    assert not result["ok"]
    projection = check(result, "projection_matches_warehouse_orders")
    assert not projection["ok"]
    assert "amount_minor" in projection["detail"]


def test_a_deleted_curated_row_is_caught(loaded) -> None:
    conn = loaded.connect()
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        with db.transaction(conn):
            conn.execute("DELETE FROM orders WHERE order_id = 'O00001'")
        result = reconcile.reconcile(conn, loaded.source_dir)
    finally:
        conn.close()

    assert not result["ok"]
    assert not check(result, "source_keys_accounted_orders")["ok"]
    assert "O00001" in check(result, "source_keys_accounted_orders")["detail"]
    assert not check(result, "projection_matches_warehouse_orders")["ok"]


def test_a_phantom_curated_row_is_caught(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "INSERT INTO customers SELECT 'C-PHANTOM', email, full_name, country, segment, "
                "is_deleted, source_created_at, source_updated_at, content_hash, row_version, "
                "first_seen_run, last_seen_run, last_batch_id, loaded_at FROM customers LIMIT 1"
            )
        result = reconcile.reconcile(conn, loaded.source_dir)
    finally:
        conn.close()

    assert not result["ok"]
    assert not check(result, "no_phantom_keys_customers")["ok"]
    assert "C-PHANTOM" in check(result, "no_phantom_keys_customers")["detail"]


def test_a_checkpoint_beyond_the_feed_is_caught(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "UPDATE etl_checkpoint SET watermark_ts = '9999-12-31T23:59:59Z', "
                "watermark_key = 'ZZZZZ' WHERE entity = 'customers'"
            )
        result = reconcile.reconcile(conn, loaded.source_dir)
    finally:
        conn.close()

    assert not result["ok"]
    assert not check(result, "checkpoint_within_feed_customers")["ok"]
    assert "9999-12-31T23:59:59Z@ZZZZZ" in check(result, "checkpoint_within_feed_customers")["detail"]


def test_a_checkpoint_that_ran_over_unlanded_rows_is_caught(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "DELETE FROM etl_landing WHERE batch_id IN "
                "(SELECT batch_id FROM etl_batch WHERE entity = 'orders' ORDER BY seq LIMIT 1)"
            )
            conn.execute(
                "UPDATE etl_checkpoint SET watermark_ts = '2026-01-05T15:00:00Z', "
                "watermark_key = 'O00020' WHERE entity = 'orders'"
            )
        result = reconcile.reconcile(conn, loaded.source_dir)
    finally:
        conn.close()

    assert not result["ok"]
    assert not check(result, "checkpoint_covers_landed_orders")["ok"]
    assert not check(result, "ledger_matches_landing_orders")["ok"]


def test_a_partial_load_reports_a_backlog_and_does_not_reconcile(warehouse) -> None:
    warehouse.generate(version=1)
    warehouse.run(batch_size=25, max_batches=1)

    result = reconcile_warehouse(warehouse)

    assert not result["ok"]
    assert not check(result, "source_keys_accounted_orders")["ok"]
    assert result["entities"]["orders"]["backlog_rows"] > 0
    assert check(result, "backlog_orders")["kind"] == verify.INFORMATIONAL


def test_reconciliation_is_read_only(loaded) -> None:
    def snapshot() -> tuple:
        conn = loaded.connect()
        try:
            return (
                conn.execute("SELECT COUNT(*) FROM etl_run").fetchone()[0],
                conn.execute("SELECT COUNT(*) FROM etl_batch").fetchone()[0],
                conn.execute("SELECT COUNT(*) FROM etl_landing").fetchone()[0],
                conn.execute("SELECT COUNT(*) FROM etl_lock").fetchone()[0],
                conn.execute("SELECT MAX(started_at) FROM etl_run").fetchone()[0],
            )
        finally:
            conn.close()

    before = snapshot()
    reconcile_warehouse(loaded)
    assert snapshot() == before


def test_the_projection_hash_uses_the_loader_definition(loaded) -> None:
    conn = loaded.connect()
    try:
        row = conn.execute(
            "SELECT natural_key, payload_json FROM etl_quarantine WHERE entity = 'orders' LIMIT 1"
        ).fetchone()
    finally:
        conn.close()
    assert row is not None

    landed = json.loads(row["payload_json"])
    record, issues = reconcile.assess(BY_NAME["orders"], landed, validate.ValidationContext())

    assert record["order_id"] == row["natural_key"]
    assert load.record_hash(record) == reconcile.projection_hash(record)
    assert validate.has_errors(issues), "this payload was quarantined, so the rules must reject it"


def test_reconcile_cli_exit_codes(loaded, capsys) -> None:
    from dip import cli

    assert cli.main(["reconcile", "--db", str(loaded.db_path), "--source-dir", str(loaded.source_dir)]) == 0
    assert "RECONCILED" in capsys.readouterr().out

    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE customers SET full_name = 'Tampered' WHERE customer_id = 'C0001'")
    finally:
        conn.close()

    assert cli.main(["reconcile", "--db", str(loaded.db_path), "--source-dir", str(loaded.source_dir)]) == 1
    assert "MISMATCH" in capsys.readouterr().out


def test_reconcile_requires_an_existing_database(tmp_path, capsys) -> None:
    from dip import cli

    missing = tmp_path / "absent.db"
    assert cli.main(["reconcile", "--db", str(missing), "--source-dir", str(tmp_path)]) == 1
    assert "database not found" in capsys.readouterr().err


def test_reconciliation_reports_a_clean_feed_pair(warehouse) -> None:
    """A hand-written feed with no defects reconciles with nothing in the quarantine."""
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-05-01T00:00:00Z"), customer_row("C2", "2026-05-01T00:00:01Z")],
        orders=[order_row("O1", "C1", "2026-05-01T00:00:02Z")],
    )
    warehouse.run(batch_size=10)

    result = reconcile_warehouse(warehouse)

    assert result["ok"], result["failures"]
    assert result["entities"]["customers"]["quarantined_keys"] == 0
    assert result["entities"]["customers"]["curated_rows"] == 2


TAMPER_SQL = {
    "customers": "UPDATE customers SET full_name = 'REGRESSED' WHERE customer_id = 'C0001'",
    "orders": "UPDATE orders SET status = 'REGRESSED' WHERE order_id = 'O00001'",
}


@pytest.mark.parametrize("entity", ["customers", "orders"])
def test_a_regressed_row_is_caught(loaded, entity: str) -> None:
    """A wrong value in a curated table is invisible to ``verify`` but not to us."""
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute(TAMPER_SQL[entity])
        assert verify.report(conn)["ok"], "the ledger and the landing zone still agree"
        result = reconcile.reconcile(conn, loaded.source_dir)
    finally:
        conn.close()

    assert not result["ok"]
    assert not check(result, f"projection_matches_warehouse_{entity}")["ok"]


def test_rejected_newest_version_without_quarantine_fails_reconcile(warehouse) -> None:
    """A watermark-skipped invalid update must fail reconcile even with an older curated row."""
    ts = "2026-05-01T10:00:00Z"
    valid = customer_row("C1", ts, email="c1@example.com", full_name="Valid")
    invalid = customer_row("C1", ts, email="not-an-email", full_name="Invalid")

    write_feed(warehouse, customers=[valid])
    warehouse.run(batch_size=10)

    write_feed(warehouse, customers=[valid, invalid])
    warehouse.run(batch_size=10)

    assert warehouse.count("SELECT COUNT(*) FROM customers WHERE customer_id = 'C1'") == 1
    assert warehouse.count("SELECT COUNT(*) FROM etl_quarantine") == 0

    result = reconcile_warehouse(warehouse)
    assert not result["ok"]
    assert not check(result, "projection_matches_warehouse_customers")["ok"]


def test_reconcile_requires_newest_rejected_version_in_quarantine(warehouse) -> None:
    """An older quarantined version for the same key must not mask a skipped newer bad version."""
    earlier = customer_row("C1", "2026-05-01T09:00:00Z", email="bad-old")
    valid = customer_row("C1", "2026-05-01T10:00:00Z", email="c1@example.com", full_name="Valid")
    skipped_bad = customer_row("C1", "2026-05-01T10:00:00Z", email="bad-new", full_name="Invalid")

    write_feed(warehouse, customers=[earlier])
    warehouse.run(batch_size=10)
    write_feed(warehouse, customers=[earlier, valid])
    warehouse.run(batch_size=10)
    write_feed(warehouse, customers=[earlier, valid, skipped_bad])
    warehouse.run(batch_size=10)

    assert warehouse.count("SELECT COUNT(*) FROM customers WHERE customer_id = 'C1'") == 1
    assert warehouse.count("SELECT COUNT(*) FROM etl_quarantine WHERE natural_key = 'C1'") == 1

    result = reconcile_warehouse(warehouse)
    assert not result["ok"]
    assert not check(result, "projection_matches_warehouse_customers")["ok"]


def test_quarantined_newest_version_with_older_curated_row_reconciles(warehouse) -> None:
    """When the newest rejected version is actually quarantined, keeping the older row is valid."""
    valid = customer_row("C1", "2026-05-01T09:00:00Z", email="c1@example.com", full_name="Valid")
    bad_later = customer_row("C1", "2026-05-01T10:00:00Z", email="not-an-email", full_name="Bad")

    write_feed(warehouse, customers=[valid])
    warehouse.run(batch_size=10)
    write_feed(warehouse, customers=[valid, bad_later])
    warehouse.run(batch_size=10)

    result = reconcile_warehouse(warehouse)
    assert result["ok"], result["failures"]


def test_an_out_of_order_duplicate_does_not_look_like_a_checkpoint_beyond_the_feed(warehouse) -> None:
    """A repeated key delivered after a newer version must not understate the feed's position."""
    newer = customer_row("C1", "2026-05-01T10:00:00Z", full_name="Ann New")
    older = customer_row("C1", "2026-05-01T09:00:00Z", full_name="Ann Old")
    write_feed(warehouse, customers=[newer], orders=[])

    # write_feed orders rows by timestamp; deliver the older duplicate last instead.
    path = warehouse.source_dir / CUSTOMERS.source_file
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(CUSTOMERS.columns))
        writer.writeheader()
        for row in (newer, older):
            writer.writerow({column: row.get(column, "") for column in CUSTOMERS.columns})

    warehouse.run(batch_size=10)
    assert warehouse.rows("SELECT full_name FROM customers WHERE customer_id = 'C1'")[0][
        "full_name"
    ] == "Ann New"

    result = reconcile_warehouse(warehouse)

    assert result["ok"], result["failures"]
    assert result["entities"]["customers"]["largest_source_position"].startswith(
        "2026-05-01T10:00:00"
    )

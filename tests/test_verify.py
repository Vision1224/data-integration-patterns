"""Verification must be able to fail.

A checker that only ever passes proves nothing, so every test here corrupts the
warehouse in one specific way and asserts that the matching check catches it.
"""

from __future__ import annotations

import pytest

from dip import db, verify


def report(warehouse) -> dict:
    conn = warehouse.connect()
    try:
        return verify.report(conn)
    finally:
        conn.close()


def failed_names(warehouse) -> set[str]:
    result = report(warehouse)
    return set(result["failures"])


def test_a_healthy_warehouse_passes_every_check(loaded) -> None:
    result = report(loaded)
    assert result["ok"], result["failures"]
    assert len(result["checks"]) >= 18


def test_a_deleted_curated_row_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        conn.execute("PRAGMA foreign_keys = OFF")  # the schema would block this; simulate a rogue edit
        with db.transaction(conn):
            conn.execute("DELETE FROM customers WHERE customer_id = 'C0050'")
    finally:
        conn.close()
    assert "every_source_key_resolved_customers" in failed_names(loaded)


def test_a_phantom_row_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "INSERT INTO customers (customer_id, email, full_name, country, segment,"
                " is_deleted, source_created_at, source_updated_at, content_hash,"
                " first_seen_run, last_seen_run, last_batch_id, loaded_at)"
                " VALUES ('C-FAKE','f@example.com','Fake','US','smb',0,"
                "'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','x','r','r','b','2026-01-01T00:00:00Z')"
            )
    finally:
        conn.close()
    assert "no_phantom_rows_customers" in failed_names(loaded)


def test_a_missing_landing_row_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("DELETE FROM etl_landing WHERE landing_id = (SELECT MIN(landing_id) FROM etl_landing)")
    finally:
        conn.close()
    assert "landing_accounted_customers" in failed_names(loaded)


def test_a_tampered_checksum_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE etl_batch SET checksum = 'deadbeef' WHERE entity = 'orders' AND seq = 0")
    finally:
        conn.close()
    assert "batch_checksums_orders" in failed_names(loaded)


def test_a_regressed_checkpoint_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "UPDATE etl_checkpoint SET watermark_ts = '2020-01-01T00:00:00Z',"
                " watermark_key = 'AAA' WHERE entity = 'orders'"
            )
    finally:
        conn.close()
    assert "checkpoint_current_orders" in failed_names(loaded)


def test_an_unbalanced_batch_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE etl_batch SET loaded = loaded + 5 WHERE entity = 'customers' AND seq = 0")
    finally:
        conn.close()
    assert "ledger_balanced_customers" in failed_names(loaded)


def test_a_dangling_quarantine_row_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE etl_quarantine SET batch_id = 'b-does-not-exist'")
    finally:
        conn.close()
    assert "quarantine_linked_to_batch" in failed_names(loaded)


def test_an_orphan_order_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        with db.transaction(conn):
            conn.execute(
                "INSERT INTO orders (order_id, customer_id, amount_minor, currency, status,"
                " ordered_at, source_updated_at, content_hash, first_seen_run, last_seen_run,"
                " last_batch_id, loaded_at)"
                " VALUES ('O-ORPHAN','C-MISSING',100,'USD','paid','2026-01-01T00:00:00Z',"
                "'2026-01-01T00:00:00Z','x','r','r','b','2026-01-01T00:00:00Z')"
            )
    finally:
        conn.close()
    assert "orders_reference_customers" in failed_names(loaded)


def test_a_stale_schema_version_is_detected(loaded) -> None:
    conn = loaded.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE etl_schema SET version = 99")
    finally:
        conn.close()
    assert "schema_version" in failed_names(loaded)


@pytest.mark.parametrize("check_name", ["sqlite_integrity", "no_duplicate_customers"])
def test_core_checks_are_present(loaded, check_name: str) -> None:
    names = {check["name"] for check in report(loaded)["checks"]}
    assert check_name in names

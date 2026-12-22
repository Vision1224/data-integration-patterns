"""Loading: classification, idempotent upserts, stale-write rejection."""

from __future__ import annotations

import pytest

from dip import db, load, schema
from dip.models import LoadStats, StagedRecord
from dip.transform import normalise_customer, normalise_order
from dip.models import RawRow


@pytest.fixture
def conn(tmp_path):
    connection = db.connect(tmp_path / "l.db")
    schema.init_db(connection)
    yield connection
    connection.close()


def staged_customer(customer_id: str, updated_at: str, segment: str = "smb") -> StagedRecord:
    payload = {
        "customer_id": customer_id,
        "email": "a@example.com",
        "full_name": "A Example",
        "country": "US",
        "segment": segment,
        "is_deleted": "0",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": updated_at,
    }
    raw = RawRow("customers", "crm.csv", 2, payload)
    return StagedRecord(raw=raw, record=normalise_customer(raw).record)


def staged_order(order_id: str, updated_at: str, amount: str = "10.00") -> StagedRecord:
    payload = {
        "order_id": order_id,
        "customer_id": "C1",
        "amount": amount,
        "currency": "USD",
        "status": "paid",
        "ordered_at": "2026-01-01T00:00:00Z",
        "updated_at": updated_at,
    }
    raw = RawRow("orders", "web.csv", 2, payload)
    return StagedRecord(raw=raw, record=normalise_order(raw).record)


def test_first_load_inserts(conn) -> None:
    stats = LoadStats()
    load.load_records(conn, "customers", [staged_customer("C1", "2026-01-05T09:00:00Z")], "r1", "b1", stats)
    assert (stats.inserted, stats.updated, stats.unchanged, stats.stale) == (1, 0, 0, 0)
    assert load.load_count(conn, "customers") == 1


def test_replaying_an_identical_row_writes_nothing(conn) -> None:
    record = staged_customer("C1", "2026-01-05T09:00:00Z")
    load.load_records(conn, "customers", [record], "r1", "b1", LoadStats())
    stats = LoadStats()
    load.load_records(conn, "customers", [record], "r2", "b1", stats)
    assert (stats.inserted, stats.updated, stats.unchanged) == (0, 0, 1)
    assert load.load_count(conn, "customers") == 1
    version = conn.execute("SELECT row_version FROM customers WHERE customer_id='C1'").fetchone()[0]
    assert version == 1, "an identical replay must not inflate the change counter"


def test_a_newer_version_updates_in_place(conn) -> None:
    load.load_records(conn, "customers", [staged_customer("C1", "2026-01-05T09:00:00Z")], "r1", "b1", LoadStats())
    stats = LoadStats()
    load.load_records(
        conn, "customers", [staged_customer("C1", "2026-01-06T09:00:00Z", "enterprise")], "r2", "b2", stats
    )
    assert (stats.updated, stats.inserted) == (1, 0)
    row = conn.execute("SELECT segment, row_version FROM customers WHERE customer_id='C1'").fetchone()
    assert (row["segment"], row["row_version"]) == ("enterprise", 2)


def test_an_older_version_cannot_overwrite_a_newer_one(conn) -> None:
    load.load_records(
        conn, "customers", [staged_customer("C1", "2026-01-06T09:00:00Z", "enterprise")], "r1", "b1", LoadStats()
    )
    stats = LoadStats()
    load.load_records(
        conn, "customers", [staged_customer("C1", "2026-01-05T09:00:00Z", "smb")], "r2", "b2", stats
    )
    assert (stats.stale, stats.updated) == (1, 0)
    row = conn.execute("SELECT segment, row_version FROM customers WHERE customer_id='C1'").fetchone()
    assert (row["segment"], row["row_version"]) == ("enterprise", 1)


def test_classify_reports_each_decision(conn) -> None:
    record = staged_customer("C1", "2026-01-05T09:00:00Z")
    digest = load.record_hash(record.record)
    assert load.classify(conn, "customers", "C1", digest, "2026-01-05T09:00:00Z") == "insert"
    load.load_records(conn, "customers", [record], "r1", "b1", LoadStats())
    assert load.classify(conn, "customers", "C1", digest, "2026-01-05T09:00:00Z") == "unchanged"
    assert load.classify(conn, "customers", "C1", "other-hash", "2026-01-04T09:00:00Z") == "stale"
    assert load.classify(conn, "customers", "C1", "other-hash", "2026-01-06T09:00:00Z") == "update"


def test_soft_delete_is_propagated(conn) -> None:
    payload = {
        "customer_id": "C1",
        "email": "a@example.com",
        "full_name": "A Example",
        "country": "US",
        "segment": "smb",
        "is_deleted": "1",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-02-01T00:00:00Z",
    }
    raw = RawRow("customers", "crm.csv", 2, payload)
    load.load_records(
        conn, "customers", [StagedRecord(raw=raw, record=normalise_customer(raw).record)],
        "r1", "b1", LoadStats(),
    )
    assert conn.execute("SELECT is_deleted FROM customers WHERE customer_id='C1'").fetchone()[0] == 1


def test_order_amounts_are_stored_as_integer_minor_units(conn) -> None:
    payload = {
        "customer_id": "C1", "email": "a@example.com", "full_name": "A", "country": "US",
        "segment": "smb", "is_deleted": "0",
        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
    }
    raw = RawRow("customers", "crm.csv", 2, payload)
    load.load_records(conn, "customers", [StagedRecord(raw=raw, record=normalise_customer(raw).record)],
                      "r1", "b1", LoadStats())
    load.load_records(conn, "orders", [staged_order("O1", "2026-01-05T09:00:00Z", "1,299.99")],
                      "r1", "b1", LoadStats())
    assert conn.execute("SELECT amount_minor FROM orders WHERE order_id='O1'").fetchone()[0] == 129999


def test_a_single_natural_key_exists_once_after_many_loads(conn) -> None:
    for index in range(5):
        load.load_records(
            conn,
            "customers",
            [staged_customer("C1", f"2026-01-0{index + 1}T09:00:00Z", f"seg{index}")],
            f"r{index}",
            f"b{index}",
            LoadStats(),
        )
    assert load.load_count(conn, "customers") == 1
    assert conn.execute("SELECT row_version FROM customers").fetchone()[0] == 5

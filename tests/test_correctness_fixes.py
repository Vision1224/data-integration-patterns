"""Regression tests for three defects the original suite did not cover.

Each test writes its own synthetic feed instead of the seeded generator, because the
generator cannot express the shapes that exposed the defects: a sub-second update, a
spreadsheet formula as a natural key and a quoted field containing a newline.
"""

from __future__ import annotations

import csv
import json

import pytest

from conftest import customer_row, order_row, write_feed
from dip import backup, db, reconcile, repair, schema, verify
from dip.entities import CUSTOMERS
from dip.extract import read_source
from dip.models import content_hash

DANGEROUS = ("=", "+", "-", "@", "\t", "\r")

FORMULA = '=HYPERLINK("http://evil.example","x")'


def customer_name(warehouse, key: str) -> str:
    return warehouse.rows(
        "SELECT full_name FROM customers WHERE customer_id = ?", (key,)
    )[0]["full_name"]


# ------------------------------------------------------------------ defect 1
# parse_ts dropped fractional seconds, so the watermark was second-precision and a
# later update in the same second was skipped. Reconcile then agreed with itself.


def test_a_sub_second_update_after_the_watermark_is_loaded(warehouse) -> None:
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00.200Z", full_name="Ann Old")],
    )
    warehouse.run(batch_size=10)
    assert customer_name(warehouse, "C1") == "Ann Old"

    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00.700Z", full_name="Ann New")],
    )
    result = warehouse.run(batch_size=10)

    assert result.stats.extracted == 1, "the .700 update sits above the .200 watermark"
    assert customer_name(warehouse, "C1") == "Ann New"
    stored = warehouse.rows(
        "SELECT source_updated_at FROM customers WHERE customer_id = 'C1'"
    )[0]["source_updated_at"]
    assert stored == "2026-01-05T09:00:00.700000Z"


def test_reconcile_fails_when_the_newest_source_version_was_never_loaded(warehouse) -> None:
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00.200Z", full_name="Ann Old")],
    )
    warehouse.run(batch_size=10)

    # The source moves on but the pipeline has not run against it yet.
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00.700Z", full_name="Ann New")],
    )

    conn = warehouse.connect()
    try:
        assert verify.report(conn)["ok"], "the warehouse is still internally consistent"
        result = reconcile.reconcile(conn, warehouse.source_dir)
    finally:
        conn.close()

    assert not result["ok"], "the warehouse does not hold the newest source version"
    projection = next(
        check
        for check in result["checks"]
        if check["name"] == "projection_matches_warehouse_customers"
    )
    assert not projection["ok"]
    assert "C1" in projection["detail"]


def test_a_legacy_second_precision_watermark_still_resumes(warehouse) -> None:
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00.200Z", full_name="Ann Old")],
    )
    warehouse.run(batch_size=10)

    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "UPDATE etl_checkpoint SET watermark_ts = ? "
                "WHERE pipeline = ? AND entity = ?",
                ("2026-01-05T09:00:00Z", "sales", "customers"),
            )
    finally:
        conn.close()

    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00.700Z", full_name="Ann New")],
    )
    first = warehouse.run(batch_size=10)
    assert first.stats.extracted == 1, "a legacy watermark must not skip the update"
    assert customer_name(warehouse, "C1") == "Ann New"

    second = warehouse.run(batch_size=10)
    assert second.stats.extracted == 0, "the widened watermark must not replay the row"


def test_a_v2_warehouse_has_its_stored_timestamps_widened_on_upgrade(warehouse) -> None:
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00Z", full_name="Ann Old")],
    )
    warehouse.run(batch_size=10)

    legacy = "2026-01-05T09:00:00Z"
    legacy_hash = content_hash(
        {
            "customer_id": "C1",
            "email": "c1@example.com",
            "full_name": "Ann Old",
            "country": "US",
            "segment": "smb",
            "is_deleted": 0,
            "source_created_at": legacy,
            "source_updated_at": legacy,
        }
    )
    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "UPDATE customers SET source_created_at = ?, source_updated_at = ?, "
                "loaded_at = ?, content_hash = ? WHERE customer_id = 'C1'",
                (legacy, legacy, legacy, legacy_hash),
            )
            conn.execute(
                "UPDATE etl_checkpoint SET watermark_ts = '2026-01-05T09:00:00Z'"
            )
            conn.execute("UPDATE etl_batch SET watermark_ts = '2026-01-05T09:00:00Z'")
            conn.execute("UPDATE etl_schema SET version = 2")
    finally:
        conn.close()

    conn = warehouse.connect()  # init_db migrates a pre-v3 database
    try:
        checkpoint_ts = conn.execute(
            "SELECT watermark_ts FROM etl_checkpoint"
        ).fetchone()[0]
        batch_ts = conn.execute("SELECT watermark_ts FROM etl_batch").fetchone()[0]
        version = conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()[0]
        row = conn.execute(
            "SELECT source_created_at, source_updated_at, loaded_at, content_hash "
            "FROM customers WHERE customer_id = 'C1'"
        ).fetchone()
        reconciled = reconcile.reconcile(conn, warehouse.source_dir)
    finally:
        conn.close()

    assert version == schema.SCHEMA_VERSION
    assert checkpoint_ts == "2026-01-05T09:00:00.000000Z"
    assert batch_ts == "2026-01-05T09:00:00.000000Z"
    assert row["source_created_at"] == "2026-01-05T09:00:00.000000Z"
    assert row["source_updated_at"] == "2026-01-05T09:00:00.000000Z"
    assert row["loaded_at"] == "2026-01-05T09:00:00.000000Z"
    assert row["content_hash"] != legacy_hash, "the hash must be rebuilt from the widened row"
    assert reconciled["ok"], reconciled["failures"]


def test_a_v2_snapshot_restores_and_reconciles(warehouse, tmp_path) -> None:
    """An upgrade must not make a snapshot taken by the previous release unusable."""
    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-01-05T09:00:00Z", full_name="Ann Old")],
    )
    warehouse.run(batch_size=10)

    legacy = "2026-01-05T09:00:00Z"
    legacy_hash = content_hash(
        {
            "customer_id": "C1",
            "email": "c1@example.com",
            "full_name": "Ann Old",
            "country": "US",
            "segment": "smb",
            "is_deleted": 0,
            "source_created_at": legacy,
            "source_updated_at": legacy,
        }
    )
    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "UPDATE customers SET source_created_at = ?, source_updated_at = ?, "
                "loaded_at = ?, content_hash = ? WHERE customer_id = 'C1'",
                (legacy, legacy, legacy, legacy_hash),
            )
            conn.execute(
                "UPDATE etl_checkpoint SET watermark_ts = '2026-01-05T09:00:00Z'"
            )
            conn.execute("UPDATE etl_batch SET watermark_ts = '2026-01-05T09:00:00Z'")
            conn.execute("UPDATE etl_schema SET version = 2")
    finally:
        conn.close()

    snapshot = tmp_path / "snapshot"
    backup.create(warehouse.db_path, snapshot)
    result = backup.restore(snapshot, tmp_path / "restored.db")

    assert result["ok"], result["failures"]
    conn = db.connect(tmp_path / "restored.db")
    try:
        assert conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()[0] == schema.SCHEMA_VERSION
        reconciled = reconcile.reconcile(conn, warehouse.source_dir)
    finally:
        conn.close()
    assert reconciled["ok"], reconciled["failures"]


# ------------------------------------------------------------------ defect 2
# export_csv wrote formula-shaped cells verbatim and silently stopped at 100,000 rows.


def test_quarantine_export_neutralises_formula_cells(warehouse, tmp_path) -> None:
    orders = [
        order_row(FORMULA, "C-MISSING", "2026-05-01T00:00:00Z"),
        order_row("+1", "C-MISSING", "2026-05-01T00:00:01Z"),
        order_row("-1", "C-MISSING", "2026-05-01T00:00:02Z"),
        order_row("@cmd", "C-MISSING", "2026-05-01T00:00:03Z"),
    ]
    write_feed(warehouse, customers=[customer_row("C1", "2026-05-01T00:00:00Z")], orders=orders)
    warehouse.run(batch_size=10)

    out = tmp_path / "quarantine.csv"
    conn = warehouse.connect()
    try:
        assert repair.export_csv(conn, "sales", out) == 4
    finally:
        conn.close()

    with out.open(newline="", encoding="utf-8") as handle:
        header, *data = list(csv.reader(handle))

    for row in data:
        for cell in row:
            assert not cell.startswith(DANGEROUS), f"live formula cell {cell!r}"

    records = [dict(zip(header, row)) for row in data]
    keys = {record["natural_key"] for record in records}
    assert "'" + FORMULA in keys
    assert {"'+1", "'-1", "'@cmd"} <= keys

    for record in records:
        payload = json.loads(record["payload_json"])
        for value in payload.values():
            assert not value.startswith(DANGEROUS), f"live formula inside payload_json: {value!r}"
    formula_payload = next(
        json.loads(record["payload_json"])
        for record in records
        if record["natural_key"] == "'" + FORMULA
    )
    assert formula_payload["order_id"] == "'" + FORMULA
    assert formula_payload["order_id"][1:] == FORMULA, "strip one apostrophe to recover"


@pytest.mark.parametrize("value", ["=1+1", "+1", "-1", "@cmd", "\tx", "\rx"])
def test_neutralise_cell_covers_every_owasp_prefix(value: str) -> None:
    assert repair.neutralise_cell(value) == "'" + value


def test_neutralise_cell_leaves_ordinary_values_alone() -> None:
    assert repair.neutralise_cell("C0001") == "C0001"
    assert repair.neutralise_cell("") == ""
    assert repair.neutralise_cell("a=b") == "a=b"


def test_neutralise_cell_escapes_its_own_escape_marker() -> None:
    """A leading apostrophe is doubled so 'strip one' is always reversible."""
    assert repair.neutralise_cell("'C1") == "''C1"
    assert repair.neutralise_cell("'C1")[1:] == "'C1"


def test_quarantine_export_writes_every_row(warehouse, tmp_path) -> None:
    """The old export stopped at 100,000 rows without saying so."""
    total = 100_001
    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            conn.executemany(
                "INSERT INTO etl_quarantine (pipeline, entity, batch_id, run_id, "
                "source_file, source_row, natural_key, error_codes, messages_json, "
                "payload_json, content_hash, status, attempts, created_at, last_attempt_at) "
                "VALUES ('sales', 'orders', 'b-x', 'r-x', 'web_orders.csv', 2, ?, "
                "'E_BAD_AMOUNT', '[]', '{}', ?, 'open', 1, "
                "'2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z')",
                [(f"K{index}", f"hash-{index}") for index in range(total)],
            )
    finally:
        conn.close()

    out = tmp_path / "everything.csv"
    conn = warehouse.connect()
    try:
        written = repair.export_csv(conn, "sales", out)
    finally:
        conn.close()

    assert written == total
    with out.open(newline="", encoding="utf-8") as handle:
        assert sum(1 for _ in csv.reader(handle)) == total + 1


# ------------------------------------------------------------------ defect 3
# read_source numbered records with enumerate(start=2), so a quoted newline shifted
# every later source_row away from the physical line the record starts on.


def test_source_row_is_the_physical_line_where_a_record_starts(tmp_path) -> None:
    path = tmp_path / CUSTOMERS.source_file
    rows = [
        customer_row("C1", "2026-01-05T09:00:00Z"),
        customer_row("C2", "2026-01-05T09:00:01Z", full_name="Bob\nMultiline"),
        customer_row("C3", "2026-01-05T09:00:02Z"),
        customer_row("C4", "2026-01-05T09:00:03Z", full_name="Dee\rMultiline"),
        customer_row("C5", "2026-01-05T09:00:04Z"),
    ]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(CUSTOMERS.columns))
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in CUSTOMERS.columns})

    parsed = read_source(path, CUSTOMERS)

    # C2 spans lines 3-4 and C4 spans 5-6: the reader counts a bare carriage return
    # inside a quoted field as a line break too.
    assert [(row.payload["customer_id"], row.source_row) for row in parsed] == [
        ("C1", 2),
        ("C2", 3),
        ("C3", 5),
        ("C4", 6),
        ("C5", 8),
    ]


def test_a_multiline_record_does_not_shift_later_source_rows(warehouse) -> None:
    write_feed(warehouse, customers=[], orders=[])
    path = warehouse.source_dir / CUSTOMERS.source_file
    rows = [
        customer_row("C1", "2026-01-05T09:00:00Z"),
        customer_row(
            "C2",
            "2026-01-05T09:00:01Z",
            email="not-an-email",
            full_name="Bob\nMultiline",
        ),
        customer_row("C3", "2026-01-05T09:00:02Z"),
    ]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(CUSTOMERS.columns))
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in CUSTOMERS.columns})

    warehouse.run(batch_size=10)

    landing = warehouse.rows(
        "SELECT natural_key, source_row FROM etl_landing WHERE entity = 'customers' "
        "ORDER BY landing_id"
    )
    quarantined = warehouse.rows(
        "SELECT natural_key, source_row FROM etl_quarantine WHERE entity = 'customers'"
    )

    assert [(row["natural_key"], row["source_row"]) for row in landing] == [
        ("C1", 2),
        ("C2", 3),
        ("C3", 5),
    ]
    assert [(row["natural_key"], row["source_row"]) for row in quarantined] == [("C2", 3)]

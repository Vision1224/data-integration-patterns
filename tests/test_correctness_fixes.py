"""Regression tests for three defects the original suite did not cover.

Each test writes its own synthetic feed instead of the seeded generator, because the
generator cannot express the shapes that exposed the defects: a sub-second update, a
spreadsheet formula as a natural key and a quoted field containing a newline.
"""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
from pathlib import Path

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


# ------------------------------------------------------- review round 2, item 1
# A snapshot written by the previous release is schema v2 with legacy second-precision
# timestamps and the old manifest shape. Opening it migrates the schema, which appends a
# version row; restore must not mistake that bookkeeping for data drift.

_OLD_TIMESTAMP_COLUMNS = (
    ("etl_run", "started_at"),
    ("etl_run", "finished_at"),
    ("etl_run", "heartbeat_at"),
    ("etl_lock", "acquired_at"),
    ("etl_lock", "lease_expires_at"),
    ("etl_checkpoint", "watermark_ts"),
    ("etl_checkpoint", "updated_at"),
    ("etl_batch", "watermark_ts"),
    ("etl_batch", "committed_at"),
    ("etl_landing", "ingested_at"),
    ("etl_quarantine", "created_at"),
    ("etl_quarantine", "last_attempt_at"),
    ("etl_quarantine", "resolved_at"),
    ("customers", "source_created_at"),
    ("customers", "source_updated_at"),
    ("customers", "loaded_at"),
    ("orders", "ordered_at"),
    ("orders", "source_updated_at"),
    ("orders", "loaded_at"),
)

_OLD_COUNT_TABLES = (
    "customers",
    "orders",
    "etl_schema",
    "etl_run",
    "etl_lock",
    "etl_checkpoint",
    "etl_batch",
    "etl_landing",
    "etl_quarantine",
)


def _narrow_timestamps(conn: sqlite3.Connection) -> None:
    for table, column in _OLD_TIMESTAMP_COLUMNS:
        conn.execute(
            f"UPDATE {table} SET {column} = substr({column}, 1, 19) || 'Z' "
            f"WHERE length({column}) = 27 AND {column} LIKE '%.%Z'"
        )


def _rebuild_curated_hashes(conn: sqlite3.Connection) -> None:
    for row in list(
        conn.execute(
            "SELECT customer_id, email, full_name, country, segment, is_deleted, "
            "source_created_at, source_updated_at FROM customers"
        )
    ):
        record = {key: row[key] for key in row.keys()}
        conn.execute(
            "UPDATE customers SET content_hash = ? WHERE customer_id = ?",
            (content_hash(record), row["customer_id"]),
        )
    for row in list(
        conn.execute(
            "SELECT order_id, customer_id, amount_minor, currency, status, ordered_at, "
            "source_updated_at FROM orders"
        )
    ):
        record = {key: row[key] for key in row.keys()}
        conn.execute(
            "UPDATE orders SET content_hash = ? WHERE order_id = ?",
            (content_hash(record), row["order_id"]),
        )


def write_old_snapshot(source_db: Path, out_dir: Path) -> Path:
    """Write a snapshot the way the previous release did.

    Schema v2, legacy second-precision timestamps and the old manifest shape. Neither
    ``backup.create`` nor ``schema.init_db`` is used: the artifact is copied with the
    SQLite backup API and described with a hand-written manifest, exactly as the old
    release did.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    artifact = out_dir / "warehouse.db"

    source = sqlite3.connect(str(source_db))
    destination = sqlite3.connect(str(artifact))
    try:
        source.backup(destination)
    finally:
        destination.close()
        source.close()

    conn = sqlite3.connect(str(artifact), isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode = DELETE")
        _narrow_timestamps(conn)
        _rebuild_curated_hashes(conn)
        conn.execute("DELETE FROM etl_schema")
        conn.execute(
            "INSERT INTO etl_schema (version, applied_at) VALUES (2, ?)",
            ("2026-01-05T09:00:00Z",),
        )
        counts = {
            table: int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in _OLD_COUNT_TABLES
        }
        checkpoints = [
            {key: row[key] for key in row.keys()}
            for row in conn.execute(
                "SELECT pipeline, entity, watermark_ts, watermark_key, rows_committed, "
                "batches FROM etl_checkpoint ORDER BY pipeline, entity"
            )
        ]
        ledger_row = conn.execute(
            "SELECT COUNT(*) AS batches, COALESCE(SUM(row_count), 0) AS row_count, "
            "COALESCE(SUM(loaded), 0) AS loaded, "
            "COALESCE(SUM(quarantined), 0) AS quarantined, "
            "COALESCE(SUM(skipped), 0) AS skipped FROM etl_batch"
        ).fetchone()
        ledger = {key: ledger_row[key] for key in ledger_row.keys()}
        fences = {
            row["pipeline"]: row["fence"]
            for row in conn.execute("SELECT pipeline, fence FROM etl_lock")
        }
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        quick = conn.execute("PRAGMA quick_check").fetchone()[0]
        foreign_keys = len(list(conn.execute("PRAGMA foreign_key_check")))
    finally:
        conn.close()

    manifest = {
        "format": "dip-backup/1",
        "dip_version": "1.1.0",
        "created_at": "2026-01-05T09:00:00Z",
        "label": None,
        "database": {
            "file": "warehouse.db",
            "size": artifact.stat().st_size,
            "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
            "journal_mode": "delete",
        },
        "schema_version": 2,
        "integrity": {
            "integrity_check": integrity,
            "quick_check": quick,
            "foreign_key_violations": foreign_keys,
        },
        "counts": counts,
        "checkpoints": checkpoints,
        "ledger": ledger,
        "fences": fences,
        "verify_ok": True,
        "verify_failures": [],
    }
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return out_dir


def test_a_snapshot_written_by_the_old_release_restores(warehouse, tmp_path) -> None:
    write_feed(warehouse, customers=[customer_row("C1", "2026-01-05T09:00:00Z")])
    warehouse.run(batch_size=10)
    snapshot = write_old_snapshot(warehouse.db_path, tmp_path / "old-snapshot")
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["schema_version"] == 2
    assert manifest["counts"]["etl_schema"] == 1

    result = backup.restore(snapshot, tmp_path / "restored.db")

    assert result["ok"], result["failures"]
    assert result["schema_version"] == {"before": 2, "after": schema.SCHEMA_VERSION}
    conn = db.connect(tmp_path / "restored.db")
    try:
        version = conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()[0]
        checkpoint = conn.execute("SELECT watermark_ts FROM etl_checkpoint").fetchone()[0]
        reconciled = reconcile.reconcile(conn, warehouse.source_dir)
    finally:
        conn.close()
    assert version == schema.SCHEMA_VERSION
    assert checkpoint == "2026-01-05T09:00:00.000000Z"
    assert reconciled["ok"], reconciled["failures"]


def test_a_tampered_old_snapshot_is_refused(warehouse, tmp_path) -> None:
    write_feed(warehouse, customers=[customer_row("C1", "2026-01-05T09:00:00Z")])
    warehouse.run(batch_size=10)
    snapshot = write_old_snapshot(warehouse.db_path, tmp_path / "old-snapshot")

    # Delete a curated row, then repair the manifest's checksum and size so the only
    # remaining disagreement is the row count. A bookkeeping row may be forgiven; a
    # missing data row must not be.
    artifact = snapshot / "warehouse.db"
    conn = sqlite3.connect(str(artifact))
    try:
        conn.execute("DELETE FROM customers WHERE customer_id = 'C1'")
        conn.commit()
    finally:
        conn.close()
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    manifest["database"]["size"] = artifact.stat().st_size
    manifest["database"]["sha256"] = hashlib.sha256(artifact.read_bytes()).hexdigest()
    (snapshot / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    target = tmp_path / "restored.db"
    with pytest.raises(backup.BackupCorrupt) as caught:
        backup.restore(snapshot, target)

    assert "counts_match_manifest" in str(caught.value)
    assert not target.exists(), "a refused restore must not touch the target"


# ------------------------------------------------------- review round 2, item 2
# Excel also accepts fullwidth formula characters, and a zero-width or format character
# before the formula character can hide it from a prefix check.

FULLWIDTH_PREFIXES = ("＝", "＋", "－", "＠")
INVISIBLE_PREFIXES = ("\u200b", "\ufeff", "\u200c", "\u200d", "\u2060", "\u00ad", "\u200e")


@pytest.mark.parametrize("prefix", FULLWIDTH_PREFIXES)
def test_neutralise_cell_covers_fullwidth_formula_prefixes(prefix: str) -> None:
    assert repair.neutralise_cell(prefix + "cmd") == "'" + prefix + "cmd"


@pytest.mark.parametrize("invisible", INVISIBLE_PREFIXES)
@pytest.mark.parametrize("formula", ("=", "+", "-", "@") + FULLWIDTH_PREFIXES)
def test_neutralise_cell_looks_past_leading_invisible_characters(
    invisible: str, formula: str
) -> None:
    value = invisible + formula + "cmd"
    assert repair.neutralise_cell(value) == "'" + value


def test_neutralise_cell_keeps_invisible_prefixes_without_a_formula() -> None:
    assert repair.neutralise_cell("\u200bhello") == "\u200bhello"
    assert repair.neutralise_cell("\ufeffC1") == "\ufeffC1"
    assert repair.neutralise_cell("\u200b") == "\u200b"


def test_quarantine_export_neutralises_fullwidth_and_hidden_formulas(
    warehouse, tmp_path
) -> None:
    keys = ["＝cmd", "\u200b=cmd", "\ufeff＋cmd"]
    orders = [
        order_row(key, "C-MISSING", f"2026-05-01T00:00:0{index}Z")
        for index, key in enumerate(keys)
    ]
    write_feed(warehouse, customers=[], orders=orders)
    warehouse.run(batch_size=10)

    out = tmp_path / "quarantine.csv"
    conn = warehouse.connect()
    try:
        assert repair.export_csv(conn, "sales", out) == len(keys)
    finally:
        conn.close()

    with out.open(newline="", encoding="utf-8") as handle:
        header, *data = list(csv.reader(handle))
    records = [dict(zip(header, row)) for row in data]

    assert {"'" + key for key in keys} <= {record["natural_key"] for record in records}
    for record in records:
        payload = json.loads(record["payload_json"])
        assert payload["order_id"] == "'" + payload["order_id"][1:]
        assert payload["order_id"][1:] in keys


# ------------------------------------------------------- review round 2, item 3
# reader.line_num is the line a record *ends* on. Counting newlines in the parsed values
# is wrong for an unterminated quoted field (which absorbs the file's final newline) and
# for extra fields (DictReader hides them in a list, so their newlines were not counted).


def _csv_line(row: dict) -> str:
    return ",".join(row.get(column, "") for column in CUSTOMERS.columns)


def test_an_unterminated_quoted_field_reports_its_start_line(tmp_path) -> None:
    path = tmp_path / CUSTOMERS.source_file
    path.write_text(
        ",".join(CUSTOMERS.columns)
        + "\n"
        + _csv_line(customer_row("C1", "2026-01-05T09:00:00Z"))
        + "\n"
        + 'C2,c2@example.com,"Bob\nMultiline\n',
        encoding="utf-8",
        newline="",
    )

    parsed = read_source(path, CUSTOMERS)

    assert [(row.payload["customer_id"], row.source_row) for row in parsed] == [
        ("C1", 2),
        ("C2", 3),
    ]


def test_extra_fields_with_a_newline_do_not_shift_later_rows(tmp_path) -> None:
    path = tmp_path / CUSTOMERS.source_file
    path.write_text(
        "\n".join(
            [
                ",".join(CUSTOMERS.columns),
                _csv_line(customer_row("C1", "2026-01-05T09:00:00Z")),
                'C2,c2@example.com,"Bob\nMultiline",US,smb,0,'
                "2026-01-01T00:00:00Z,2026-01-05T09:00:00Z",
                "C3,c3@example.com,Dee,US,smb,0,2026-01-01T00:00:00Z,"
                '2026-01-05T09:00:00Z,EXTRA,"q\nr"',
                _csv_line(customer_row("C4", "2026-01-05T09:00:00Z")),
            ]
        )
        + "\n",
        encoding="utf-8",
        newline="",
    )

    parsed = read_source(path, CUSTOMERS)

    assert [(row.payload["customer_id"], row.source_row) for row in parsed] == [
        ("C1", 2),
        ("C2", 3),
        ("C3", 5),
        ("C4", 7),
    ]


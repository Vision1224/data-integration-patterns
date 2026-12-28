"""The CLI is the documented entry point, so it is tested as a user would drive it."""

from __future__ import annotations

import json
import sqlite3

import pytest

from conftest import customer_row, order_row, write_feed
from dip import db
from dip.cli import main


@pytest.fixture
def cwd(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    return tmp_path


def test_init_creates_the_schema(cwd, capsys) -> None:
    from dip.schema import SCHEMA_VERSION

    assert main(["init", "--db", "wh.db"]) == 0
    assert f"schema version {SCHEMA_VERSION}" in capsys.readouterr().out
    with sqlite3.connect("wh.db") as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"customers", "orders", "etl_batch", "etl_quarantine", "etl_checkpoint"} <= tables


def test_generate_writes_both_feeds(cwd, capsys) -> None:
    assert main(["generate", "--out", "data/raw"]) == 0
    out = capsys.readouterr().out
    assert "customers" in out and "orders" in out
    assert (cwd / "data/raw/crm_customers.csv").exists()
    assert (cwd / "data/raw/web_orders.csv").exists()


def test_the_documented_quickstart_works(cwd, capsys) -> None:
    assert main(["generate", "--out", "data/raw", "--version", "1"]) == 0
    assert main(["run", "--db", "wh.db", "--source-dir", "data/raw", "--batch-size", "50"]) == 0
    run_out = capsys.readouterr().out
    assert "status=succeeded" in run_out
    assert "loaded 410" in run_out

    assert main(["verify", "--db", "wh.db"]) == 0
    assert "VERIFIED" in capsys.readouterr().out

    assert main(["status", "--db", "wh.db"]) == 0
    status_out = capsys.readouterr().out
    assert "checkpoints" in status_out
    assert "quarantine" in status_out


def test_run_json_output_is_machine_readable(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw"])
    capsys.readouterr()
    assert main(["run", "--db", "wh.db", "--source-dir", "data/raw", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "succeeded"
    assert payload["stats"]["extracted"] == 422
    assert payload["stats"]["quarantined"] == 10
    assert set(payload["entities"]) == {"customers", "orders"}


def test_status_json_reports_checkpoints_and_runs(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    capsys.readouterr()
    assert main(["status", "--db", "wh.db", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert {item["entity"] for item in payload["checkpoints"]} == {"customers", "orders"}
    assert all(item["watermark_ts"] for item in payload["checkpoints"])
    assert payload["runs"][0]["status"] == "succeeded"


def test_quarantine_list_and_export(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    capsys.readouterr()

    assert main(["quarantine", "list", "--db", "wh.db", "--json"]) == 0
    entries = json.loads(capsys.readouterr().out)
    assert len(entries) == 10
    assert "E_ORPHAN_CUSTOMER" in {code for entry in entries for code in entry["error_codes"]}

    assert main(["quarantine", "export", "--db", "wh.db", "--out", "q.csv"]) == 0
    assert (cwd / "q.csv").read_text(encoding="utf-8").count("\n") >= 11


def test_quarantine_replay_promotes_repairable_records(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw", "--version", "1"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    main(["generate", "--out", "data/raw", "--version", "2"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    capsys.readouterr()

    assert main(["quarantine", "replay", "--db", "wh.db", "--entity", "orders"]) == 0
    assert "replayed" in capsys.readouterr().out

    with sqlite3.connect("wh.db") as conn:
        assert conn.execute("SELECT COUNT(*) FROM orders WHERE order_id='O00012'").fetchone()[0] == 1


def test_discard_removes_a_record_from_the_backlog(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    capsys.readouterr()
    assert main(["quarantine", "list", "--db", "wh.db", "--json"]) == 0
    first = json.loads(capsys.readouterr().out)[0]["quarantine_id"]

    assert main(["quarantine", "discard", "--db", "wh.db", "--id", str(first)]) == 0
    assert "discarded" in capsys.readouterr().out

    assert main(["quarantine", "list", "--db", "wh.db", "--json"]) == 0
    remaining = json.loads(capsys.readouterr().out)
    assert len(remaining) == 9
    assert first not in {entry["quarantine_id"] for entry in remaining}


def test_reset_requires_confirmation(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    capsys.readouterr()
    assert main(["reset", "--db", "wh.db"]) == 2
    assert "refusing" in capsys.readouterr().err
    assert main(["reset", "--db", "wh.db", "--yes"]) == 0
    assert "cleared" in capsys.readouterr().out


def test_verify_exits_non_zero_on_a_broken_warehouse(cwd, capsys) -> None:
    main(["generate", "--out", "data/raw"])
    main(["run", "--db", "wh.db", "--source-dir", "data/raw"])
    capsys.readouterr()

    conn = db.connect("wh.db")
    try:
        with db.transaction(conn):
            conn.execute("UPDATE etl_batch SET loaded = loaded + 1")
    finally:
        conn.close()

    assert main(["verify", "--db", "wh.db"]) == 1
    assert "FAILED" in capsys.readouterr().out


def test_version_and_unknown_commands(cwd, capsys) -> None:
    from dip import __version__

    with pytest.raises(SystemExit) as exit_info:
        main(["--version"])
    assert exit_info.value.code == 0
    assert f"dip {__version__}" in capsys.readouterr().out

    with pytest.raises(SystemExit) as exit_info:
        main(["not-a-command"])
    assert exit_info.value.code == 2


def test_a_busy_pipeline_exits_with_code_two(cwd, capsys) -> None:
    from dip import runlog

    main(["generate", "--out", "data/raw"])
    conn = db.connect("wh.db")
    try:
        from dip import schema

        schema.init_db(conn)
        with db.transaction(conn):
            runlog.start_run(conn, "sales", lease_seconds=300)
    finally:
        conn.close()

    assert main(["run", "--db", "wh.db", "--source-dir", "data/raw"]) == 2
    assert "leased" in capsys.readouterr().err


def test_quarantine_list_filters_by_entity_before_the_limit(cwd, capsys, warehouse) -> None:
    # An order is rejected first, then three customers. With --entity orders the limit
    # must count order rows, not the newest rows of every entity.
    write_feed(
        warehouse,
        customers=[],
        orders=[order_row("O1", "C-MISSING", "2026-01-05T09:00:00Z")],
    )
    warehouse.run(batch_size=10)
    write_feed(
        warehouse,
        customers=[
            customer_row(f"C{i}", "2026-01-05T09:00:00Z", email="not-an-email")
            for i in range(1, 4)
        ],
        orders=[],
    )
    warehouse.run(batch_size=10)
    capsys.readouterr()

    assert main(
        [
            "quarantine",
            "list",
            "--db",
            str(warehouse.db_path),
            "--entity",
            "orders",
            "--limit",
            "3",
            "--json",
        ]
    ) == 0
    entries = json.loads(capsys.readouterr().out)
    assert [entry["natural_key"] for entry in entries] == ["O1"]


"""Lease fencing: a writer whose lease was taken over must stop, silently.

Before the fence, three things went wrong when a run outlived its lease:

* nothing renewed the expiry, so a slow batch silently lost the lease;
* the batch transaction did not check ownership, so the stale run kept writing landing
  rows, curated rows, ledger entries and checkpoints behind the new owner;
* ``finish_run`` wrote its own status unconditionally, turning the ``aborted`` verdict
  the new owner had recorded into ``failed``.

These tests pin the corrected behaviour with two connections and a forced expiry, so
they are deterministic - no threads, no sleeps.
"""

from __future__ import annotations

import sqlite3

import pytest

from conftest import Warehouse
from dip import db, repair, runlog, schema, verify
from dip.entities import SPECS
from dip.pipeline import Hooks, Pipeline, PipelineConfig


def start(warehouse: Warehouse, lease_seconds: int = 300) -> runlog.RunHandle:
    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            return runlog.start_run(conn, "sales", lease_seconds=lease_seconds)
    finally:
        conn.close()


def lease_row(warehouse: Warehouse) -> sqlite3.Row:
    conn = warehouse.connect()
    try:
        return conn.execute("SELECT * FROM etl_lock WHERE pipeline = 'sales'").fetchone()
    finally:
        conn.close()


def force_expiry(warehouse: Warehouse) -> None:
    """Model the lease TTL elapsing while the owner is still working."""
    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            conn.execute(
                "UPDATE etl_lock SET lease_expires_at = '1970-01-01T00:00:00Z' "
                "WHERE pipeline = 'sales'"
            )
    finally:
        conn.close()


def run_row(warehouse: Warehouse, run_id: str) -> sqlite3.Row:
    conn = warehouse.connect()
    try:
        return conn.execute("SELECT * FROM etl_run WHERE run_id = ?", (run_id,)).fetchone()
    finally:
        conn.close()


def test_a_takeover_bumps_the_fencing_token(warehouse) -> None:
    stale = start(warehouse, lease_seconds=0)  # expiry already elapsed: models a dead run
    current = start(warehouse, lease_seconds=300)

    assert current.fence == stale.fence + 1
    assert lease_row(warehouse)["run_id"] == current.run_id
    assert run_row(warehouse, stale.run_id)["status"] == "aborted"


def test_a_live_lease_still_refuses_a_second_run(warehouse) -> None:
    first = start(warehouse, lease_seconds=300)

    with pytest.raises(runlog.PipelineBusy):
        start(warehouse, lease_seconds=300)

    row = lease_row(warehouse)
    assert (row["run_id"], row["fence"]) == (first.run_id, first.fence)
    assert run_row(warehouse, first.run_id)["status"] == "running"


def test_a_stale_writer_cannot_renew(warehouse) -> None:
    stale = start(warehouse, lease_seconds=0)
    current = start(warehouse, lease_seconds=300)
    expires = lease_row(warehouse)["lease_expires_at"]

    conn = warehouse.connect()
    try:
        assert runlog.hold_lease(conn, stale, 600) is False
        with pytest.raises(runlog.LeaseLost):
            runlog.assert_lease(conn, stale, 600)
    finally:
        conn.close()

    assert lease_row(warehouse)["lease_expires_at"] == expires, "a stale writer cannot extend it"
    assert lease_row(warehouse)["run_id"] == current.run_id


def test_a_stale_writer_cannot_finalise_or_steal_the_lock(warehouse) -> None:
    stale = start(warehouse, lease_seconds=0)
    current = start(warehouse, lease_seconds=300)

    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            assert runlog.finish_run(conn, stale, "failed", error="boom") is False
    finally:
        conn.close()

    aborted = run_row(warehouse, stale.run_id)
    assert aborted["status"] == "aborted", "the aborted status is not overwritten"
    assert "orphaned" in aborted["error"]

    row = lease_row(warehouse)
    assert (row["run_id"], row["fence"]) == (current.run_id, current.fence), (
        "the new owner's lock is left exactly as the new owner set it"
    )


def test_a_stale_writer_cannot_inflate_counters(warehouse) -> None:
    stale = start(warehouse, lease_seconds=0)
    start(warehouse, lease_seconds=300)

    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            runlog.record_batch_progress(conn, stale, 99, 99, 99, 99)
    finally:
        conn.close()

    row = run_row(warehouse, stale.run_id)
    assert (row["rows_extracted"], row["rows_loaded"], row["batches"]) == (0, 0, 0)


def test_renewal_extends_the_lease(warehouse) -> None:
    handle = start(warehouse, lease_seconds=1)
    before = lease_row(warehouse)["lease_expires_at"]

    conn = warehouse.connect()
    try:
        assert runlog.hold_lease(conn, handle, 600) is True
    finally:
        conn.close()

    assert lease_row(warehouse)["lease_expires_at"] > before


def test_a_superseded_run_stops_before_its_next_batch(warehouse) -> None:
    """The realistic case: a run is mid-flight when another process takes the lease."""
    warehouse.generate(version=1)
    stolen: list[runlog.RunHandle] = []

    def steal(entity: str, seq: int, count: int) -> None:
        if entity == "customers" and seq == 0 and not stolen:
            force_expiry(warehouse)
            stolen.append(start(warehouse, lease_seconds=300))

    config = PipelineConfig(
        db_path=warehouse.db_path, source_dir=warehouse.source_dir, batch_size=25
    )
    with Pipeline(config, hooks=Hooks(on_batch_commit=steal)) as pipeline:
        with pytest.raises(runlog.LeaseLost):
            pipeline.run()

    assert stolen, "the takeover happened after the first batch committed"

    committed = warehouse.rows(
        "SELECT COALESCE(SUM(row_count), 0) AS seen, COALESCE(SUM(loaded), 0) AS loaded "
        "FROM etl_batch WHERE entity = 'customers'"
    )[0]
    assert committed["seen"] == 25, "exactly the one batch that committed before the takeover"
    assert warehouse.count("SELECT COUNT(*) FROM customers") == committed["loaded"]
    assert warehouse.count("SELECT COUNT(*) FROM etl_batch WHERE entity = 'orders'") == 0

    stale_run = warehouse.rows(
        "SELECT status, error FROM etl_run ORDER BY started_at, rowid LIMIT 1"
    )[0]
    assert stale_run["status"] == "aborted"
    assert "orphaned" in stale_run["error"]


def test_the_superseded_run_leaves_a_recoverable_warehouse(warehouse) -> None:
    warehouse.generate(version=1)
    stolen: list[runlog.RunHandle] = []

    def steal(entity: str, seq: int, count: int) -> None:
        if entity == "customers" and seq == 0 and not stolen:
            force_expiry(warehouse)
            stolen.append(start(warehouse, lease_seconds=300))

    config = PipelineConfig(
        db_path=warehouse.db_path, source_dir=warehouse.source_dir, batch_size=25
    )
    with Pipeline(config, hooks=Hooks(on_batch_commit=steal)) as pipeline:
        with pytest.raises(runlog.LeaseLost):
            pipeline.run()

    force_expiry(warehouse)  # the thief's lease must lapse before the retry may run
    result = warehouse.run(batch_size=25)
    assert result.status == "succeeded"
    assert warehouse.count("SELECT COUNT(*) FROM customers") == 116
    assert warehouse.count("SELECT COUNT(*) FROM orders") == 294

    conn = warehouse.connect()
    try:
        report = verify.report(conn)
    finally:
        conn.close()
    assert report["ok"], report["failures"]


def test_a_v1_database_is_upgraded_to_the_fence_schema(tmp_path) -> None:
    """Existing files must gain the column rather than fail or lose their row."""
    conn = db.connect(tmp_path / "legacy.db")
    try:
        conn.executescript(
            """
            CREATE TABLE etl_schema (version INTEGER NOT NULL, applied_at TEXT NOT NULL);
            CREATE TABLE etl_lock (
                pipeline TEXT PRIMARY KEY, run_id TEXT NOT NULL,
                acquired_at TEXT NOT NULL, lease_expires_at TEXT NOT NULL
            );
            INSERT INTO etl_schema VALUES (1, '2026-01-01T00:00:00Z');
            INSERT INTO etl_lock VALUES ('sales', 'run-legacy', '2026-01-01T00:00:00Z',
                                         '2026-01-01T00:05:00Z');
            """
        )
        schema.init_db(conn)

        columns = {row[1] for row in conn.execute("PRAGMA table_info(etl_lock)")}
        assert "fence" in columns
        row = conn.execute("SELECT run_id, fence FROM etl_lock").fetchone()
        assert (row["run_id"], row["fence"]) == ("run-legacy", 0)
        assert conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()[0] == schema.SCHEMA_VERSION
    finally:
        conn.close()


def test_the_cli_maps_a_lost_lease_to_exit_two(monkeypatch, tmp_path, capsys) -> None:
    """Mapping only: the takeover itself is covered above, so the exception is injected."""
    from dip import cli
    from dip.pipeline import Pipeline

    def fenced_out(self) -> None:
        raise runlog.LeaseLost("run-x no longer owns pipeline 'sales'")

    monkeypatch.setattr(Pipeline, "run", fenced_out)
    code = cli.main(["run", "--db", str(tmp_path / "w.db"), "--source-dir", str(tmp_path / "raw")])

    assert code == 2
    assert "was superseded" in capsys.readouterr().err


# ---------------------------------------------------------------------------------
# Finalisation: a takeover after the last batch must not become a false success.


def steal_at_finalisation(warehouse: Warehouse) -> tuple:
    """Hook that takes over once the last batch has committed.

    ``max_batches=1`` makes the orders batch the final one, so the takeover lands
    between the last commit and ``close_run`` - the window the review identified.
    """
    stolen: list[runlog.RunHandle] = []

    def steal(entity: str, seq: int, count: int) -> None:
        if entity == "orders" and seq == 0 and not stolen:
            force_expiry(warehouse)
            stolen.append(start(warehouse, lease_seconds=300))

    return steal, stolen


def finalisation_config(warehouse: Warehouse) -> PipelineConfig:
    return PipelineConfig(
        db_path=warehouse.db_path,
        source_dir=warehouse.source_dir,
        batch_size=25,
        max_batches=1,
    )


def run_statuses(warehouse: Warehouse) -> dict[str, int]:
    return {
        row["status"]: row["n"]
        for row in warehouse.rows("SELECT status, COUNT(*) AS n FROM etl_run GROUP BY status")
    }


def test_a_takeover_before_finalisation_cannot_report_success(warehouse) -> None:
    warehouse.generate(version=1)
    steal, stolen = steal_at_finalisation(warehouse)

    with Pipeline(finalisation_config(warehouse), hooks=Hooks(on_batch_commit=steal)) as pipeline:
        with pytest.raises(runlog.LeaseLost):
            pipeline.run()  # a RunResult here would be a false success

    assert stolen, "the takeover happened after the last batch committed"
    for entity in ("customers", "orders"):
        committed = warehouse.count(
            f"SELECT COALESCE(SUM(loaded), 0) FROM etl_batch WHERE entity = '{entity}'"
        )
        assert committed > 0
        assert warehouse.count(f"SELECT COUNT(*) FROM {entity}") == committed, (
            "committed batches survive the refused finalisation"
        )


def test_a_takeover_before_finalisation_keeps_the_aborted_status(warehouse) -> None:
    warehouse.generate(version=1)
    steal, stolen = steal_at_finalisation(warehouse)

    with Pipeline(finalisation_config(warehouse), hooks=Hooks(on_batch_commit=steal)) as pipeline:
        with pytest.raises(runlog.LeaseLost):
            pipeline.run()

    statuses = run_statuses(warehouse)
    assert "succeeded" not in statuses, "the superseded run is never marked succeeded"
    assert "failed" not in statuses, "the superseded run keeps the aborted verdict"
    assert statuses.get("aborted") == 1
    assert statuses.get("running") == 1, "the new owner still holds the lease"


def test_the_cli_exits_two_when_superseded_before_finalisation(warehouse, monkeypatch, capsys) -> None:
    """Real CLI, real pipeline, real takeover - only the hook is injected."""
    from dip import cli

    warehouse.generate(version=1)
    steal, stolen = steal_at_finalisation(warehouse)

    class StealingPipeline(Pipeline):
        def __init__(self, config: PipelineConfig) -> None:
            super().__init__(config, hooks=Hooks(on_batch_commit=steal))

    monkeypatch.setattr(cli, "Pipeline", StealingPipeline)
    code = cli.main([
        "run",
        "--db", str(warehouse.db_path),
        "--source-dir", str(warehouse.source_dir),
        "--batch-size", "25",
        "--max-batches", "1",
    ])
    captured = capsys.readouterr()

    assert stolen
    assert code == 2, "a superseded run must not exit 0"
    assert "status=succeeded" not in captured.out
    assert "was superseded" in captured.err


def test_a_superseded_replay_cannot_report_success(warehouse, monkeypatch) -> None:
    warehouse.generate(version=1)
    warehouse.run(batch_size=50)  # seeds the quarantine replay works on

    real = repair._replay_entity
    stolen: list[runlog.RunHandle] = []
    last_entity = SPECS[-1].name

    def spy(conn, pipeline, spec, handle):
        result = real(conn, pipeline, spec, handle)  # the real replay work
        if spec.name == last_entity and not stolen:
            force_expiry(warehouse)
            stolen.append(start(warehouse, lease_seconds=300))
        return result

    monkeypatch.setattr(repair, "_replay_entity", spy)

    conn = warehouse.connect()
    try:
        with pytest.raises(runlog.LeaseLost):
            repair.replay(conn, "sales")
    finally:
        conn.close()

    assert stolen
    replay_runs = warehouse.rows("SELECT status FROM etl_run WHERE mode = 'replay'")
    assert [row["status"] for row in replay_runs] == ["aborted"], (
        "the superseded replay is aborted, never succeeded"
    )


def test_the_cli_replay_exits_two_when_superseded(warehouse, monkeypatch, capsys) -> None:
    from dip import cli

    warehouse.generate(version=1)
    warehouse.run(batch_size=50)

    real = repair._replay_entity
    stolen: list[runlog.RunHandle] = []
    last_entity = SPECS[-1].name

    def spy(conn, pipeline, spec, handle):
        result = real(conn, pipeline, spec, handle)
        if spec.name == last_entity and not stolen:
            force_expiry(warehouse)
            stolen.append(start(warehouse, lease_seconds=300))
        return result

    monkeypatch.setattr(repair, "_replay_entity", spy)
    code = cli.main(["quarantine", "replay", "--db", str(warehouse.db_path)])

    assert stolen
    assert code == 2
    assert "replay was superseded" in capsys.readouterr().err


def test_stale_handle_cannot_update_quarantine_on_still_rejected_replay(warehouse) -> None:
    """A replay whose lease was taken over must not bump quarantine failure metadata."""
    from conftest import customer_row, write_feed
    from dip.entities import BY_NAME

    write_feed(
        warehouse,
        customers=[customer_row("C1", "2026-05-01T10:00:00Z", email="not-an-email")],
    )
    warehouse.run(batch_size=10)

    before = warehouse.rows(
        "SELECT attempts, last_attempt_at, error_codes, messages_json "
        "FROM etl_quarantine WHERE natural_key = 'C1'"
    )
    assert len(before) == 1
    snapshot = tuple(before[0])

    stale = start(warehouse, lease_seconds=0)
    current = start(warehouse, lease_seconds=300)

    conn = warehouse.connect()
    try:
        with pytest.raises(runlog.LeaseLost):
            repair._replay_entity(conn, "sales", BY_NAME["customers"], stale)
    finally:
        conn.close()

    after = warehouse.rows(
        "SELECT attempts, last_attempt_at, error_codes, messages_json "
        "FROM etl_quarantine WHERE natural_key = 'C1'"
    )
    assert tuple(after[0]) == snapshot
    lock = lease_row(warehouse)
    assert (lock["run_id"], lock["fence"]) == (current.run_id, current.fence)

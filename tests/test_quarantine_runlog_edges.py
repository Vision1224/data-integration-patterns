"""Edge behaviour for quarantine bookkeeping and run lifecycle.

The fixtures use only synthetic rows, fixed timestamps and a two-entity schema. The
tests pin the public ordering/limit contracts, the repeated-record counters, the
resolution transitions and the lease-fencing failure paths.
"""

from __future__ import annotations

import json
import sqlite3

import pytest

from dip import db, quarantine, runlog, schema
from dip.models import Issue, RawRow, content_hash

PIPELINE = "sales"
OTHER_PIPELINE = "other"
T0 = "2026-01-05T09:00:00.000000Z"
T1 = "2026-01-05T10:00:00.000000Z"
T2 = "2026-01-05T11:00:00.000000Z"
T3 = "2026-01-05T12:00:00.000000Z"
EXPIRED = "1970-01-01T00:00:00.000000Z"


@pytest.fixture
def conn(tmp_path):
    connection = db.connect(tmp_path / "edges.db")
    schema.init_db(connection)
    try:
        yield connection
    finally:
        connection.close()


def issue(
    code: str, field: str = "amount", message: str = "bad", severity: str = "error"
) -> Issue:
    return Issue(code=code, field=field, message=message, severity=severity)


def raw_order(
    key: str = "O1",
    *,
    source_file: str = "web_orders.csv",
    source_row: int = 2,
    **overrides,
) -> RawRow:
    payload = {
        "order_id": key,
        "customer_id": "C1",
        "amount": "10.00",
        "currency": "USD",
        "status": "paid",
        "ordered_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    payload.update(overrides)
    return RawRow("orders", source_file, source_row, payload)


def raw_customer(key: str = "C1", **overrides) -> RawRow:
    payload = {
        "customer_id": key,
        "email": f"{key.lower()}@example.com",
        "full_name": f"Customer {key}",
        "country": "US",
        "segment": "smb",
        "is_deleted": "0",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    payload.update(overrides)
    return RawRow("customers", "crm_customers.csv", 2, payload)


def record(
    conn: sqlite3.Connection,
    raw: RawRow,
    issues: list[Issue] | None = None,
    *,
    pipeline: str = PIPELINE,
    batch: str = "b1",
    run: str = "r1",
    now: str = T0,
) -> sqlite3.Row:
    if issues is None:
        issues = [issue("E_BAD_AMOUNT")]
    with db.transaction(conn):
        quarantine.record(conn, pipeline, raw, issues, batch, run, now=now)
    return conn.execute(
        "SELECT * FROM etl_quarantine WHERE pipeline = ? AND entity = ? AND content_hash = ?",
        (pipeline, raw.entity, content_hash(dict(raw.payload))),
    ).fetchone()


def entries(
    conn: sqlite3.Connection,
    *,
    pipeline: str = PIPELINE,
    entity: str = "orders",
    status: str | None = None,
) -> list[sqlite3.Row]:
    sql = "SELECT * FROM etl_quarantine WHERE pipeline = ? AND entity = ?"
    params: list[object] = [pipeline, entity]
    if status is not None:
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY quarantine_id"
    return list(conn.execute(sql, params))


def entry_ids(entries: list[quarantine.QuarantineEntry]) -> list[int]:
    return [entry.quarantine_id for entry in entries]


def entry(conn: sqlite3.Connection, quarantine_id: int) -> sqlite3.Row:
    return conn.execute(
        "SELECT * FROM etl_quarantine WHERE quarantine_id = ?", (quarantine_id,)
    ).fetchone()


def start(
    conn: sqlite3.Connection,
    *,
    pipeline: str = PIPELINE,
    lease_seconds: int = 300,
    mode: str = "incremental",
) -> runlog.RunHandle:
    with db.transaction(conn):
        return runlog.start_run(conn, pipeline, mode=mode, lease_seconds=lease_seconds)


def expire(conn: sqlite3.Connection, pipeline: str = PIPELINE) -> None:
    with db.transaction(conn):
        conn.execute(
            "UPDATE etl_lock SET lease_expires_at = ? WHERE pipeline = ?",
            (EXPIRED, pipeline),
        )


def insert_run(
    conn: sqlite3.Connection,
    run_id: str,
    pipeline: str,
    started_at: str,
    status: str = "succeeded",
) -> None:
    with db.transaction(conn):
        conn.execute(
            "INSERT INTO etl_run (run_id, pipeline, mode, status, started_at, heartbeat_at) "
            "VALUES (?, ?, 'incremental', ?, ?, ?)",
            (run_id, pipeline, status, started_at, started_at),
        )


def reopen_replayed(conn: sqlite3.Connection) -> sqlite3.Row:
    raw = raw_order("O1")
    record(conn, raw, [issue("E_BAD_AMOUNT")], batch="b1", run="r1", now=T0)
    quarantine.mark_resolved(
        conn, entries(conn)[0]["quarantine_id"], "replayed", "r-replay", now=T1
    )
    record(
        conn,
        raw,
        [issue("E_BAD_AMOUNT", message="again")],
        batch="b2",
        run="r2",
        now=T2,
    )
    return entries(conn)[0]


def test_empty_quarantine_and_runlog_state(conn) -> None:
    assert quarantine.counts(conn) == {}
    assert quarantine.counts(conn, PIPELINE) == {}
    assert quarantine.open_entries(conn, PIPELINE) == []
    assert quarantine.open_entries(conn, PIPELINE, limit=None) == []
    assert quarantine.all_entries(conn, PIPELINE, limit=None) == []
    assert quarantine.all_entries(conn, PIPELINE) == []
    assert quarantine.known_bad_hashes(conn, PIPELINE, "orders") == set()
    assert runlog.recent_runs(conn) == []
    assert runlog.recent_runs(conn, PIPELINE) == []
    assert runlog.lease_status(conn, PIPELINE) is None
    assert runlog.current_run(conn, "run-missing") is None


def test_open_entries_are_ascending_and_limited(conn) -> None:
    first = record(conn, raw_order("O1"), now=T0)
    second = record(conn, raw_order("O2"), now=T1)
    third = record(conn, raw_order("O3"), now=T2)
    ids = [first["quarantine_id"], second["quarantine_id"], third["quarantine_id"]]

    assert entry_ids(quarantine.open_entries(conn, PIPELINE)) == ids
    assert entry_ids(quarantine.open_entries(conn, PIPELINE, limit=2)) == ids[:2]
    assert entry_ids(quarantine.open_entries(conn, PIPELINE, limit=None)) == ids

    customer = record(conn, raw_customer("C9"), now=T2)
    assert (
        entry_ids(quarantine.open_entries(conn, PIPELINE, "orders", limit=2)) == ids[:2]
    )
    assert entry_ids(quarantine.open_entries(conn, PIPELINE, "customers", limit=2)) == [
        customer["quarantine_id"]
    ]


@pytest.mark.xfail(
    strict=True,
    reason=(
        "open_entries treats limit=0 as 'no limit' because of `if limit:`; an explicit "
        "zero limit must return no rows, unlike all_entries which honours LIMIT 0"
    ),
)
def test_open_entries_with_an_explicit_zero_limit_returns_nothing(conn) -> None:
    record(conn, raw_order("O1"), now=T0)
    assert quarantine.open_entries(conn, PIPELINE, limit=0) == []


def test_all_entries_are_descending_and_limited(conn) -> None:
    ids = [
        record(conn, raw_order(key), now=T0)["quarantine_id"]
        for key in ("O1", "O2", "O3", "O4")
    ]

    assert entry_ids(quarantine.all_entries(conn, PIPELINE, limit=None)) == list(
        reversed(ids)
    )
    assert (
        entry_ids(quarantine.all_entries(conn, PIPELINE, limit=2))
        == list(reversed(ids))[:2]
    )
    assert quarantine.all_entries(conn, PIPELINE, limit=0) == []


def test_all_entries_defaults_to_the_newest_fifty(conn) -> None:
    ids = [
        record(conn, raw_order(f"O{index:02d}"), now=T0)["quarantine_id"]
        for index in range(1, 52)
    ]

    rows = quarantine.all_entries(conn, PIPELINE)
    assert len(rows) == 50
    assert entry_ids(rows) == list(reversed(ids))[:-1]


def test_counts_group_by_status_and_pipeline(conn) -> None:
    open_one = record(conn, raw_order("O1"), now=T0)
    open_two = record(conn, raw_order("O2"), now=T0)
    replayed = record(conn, raw_order("O3"), now=T0)
    discarded = record(conn, raw_customer("C1"), now=T0)
    other = record(conn, raw_order("X1"), pipeline=OTHER_PIPELINE, now=T0)

    quarantine.mark_resolved(
        conn, replayed["quarantine_id"], "replayed", "r-replay", now=T1
    )
    quarantine.mark_resolved(
        conn, discarded["quarantine_id"], "discarded", "operator", now=T2
    )

    assert quarantine.counts(conn, PIPELINE) == {
        "open": 2,
        "replayed": 1,
        "discarded": 1,
    }
    assert quarantine.counts(conn, OTHER_PIPELINE) == {"open": 1}
    assert quarantine.counts(conn) == {"open": 3, "replayed": 1, "discarded": 1}
    assert open_one["quarantine_id"] != open_two["quarantine_id"]
    assert other["quarantine_id"] != open_one["quarantine_id"]


def test_repeated_identical_rejection_keeps_one_row_and_bumps_attempts(conn) -> None:
    raw = raw_order("O1")
    first = record(
        conn,
        raw,
        [issue("E_BAD_AMOUNT", message="first")],
        batch="b1",
        run="r1",
        now=T0,
    )
    second = record(
        conn,
        raw,
        [issue("E_BAD_AMOUNT", message="second")],
        batch="b2",
        run="r2",
        now=T1,
    )

    assert first["quarantine_id"] == second["quarantine_id"]
    assert len(entries(conn)) == 1
    row = entries(conn)[0]
    assert row["attempts"] == 2
    assert row["status"] == "open"
    assert row["batch_id"] == "b2"
    assert row["run_id"] == "r2"
    assert row["created_at"] == T0
    assert row["last_attempt_at"] == T1
    assert json.loads(row["messages_json"])[0]["message"] == "second"
    assert row["error_codes"] == "E_BAD_AMOUNT"


def test_same_natural_key_with_a_different_payload_is_a_distinct_entry(conn) -> None:
    record(conn, raw_order("O1", amount="10.00"), now=T0)
    record(conn, raw_order("O1", amount="20.00"), now=T1)

    rows = entries(conn)
    assert len(rows) == 2
    assert {row["natural_key"] for row in rows} == {"O1"}
    assert {row["attempts"] for row in rows} == {1}
    assert {row["error_codes"] for row in rows} == {"E_BAD_AMOUNT"}


def test_record_stores_payload_provenance_and_all_issues(conn) -> None:
    raw = raw_order("O7", source_row=42, note="caf\u00e9")
    issues = [issue("E_Z", "amount", "z"), issue("E_A", "currency", "a")]

    row = record(conn, raw, issues, batch="b9", run="r9", now=T2)

    assert row["natural_key"] == "O7"
    assert row["source_file"] == "web_orders.csv"
    assert row["source_row"] == 42
    assert row["error_codes"] == "E_A,E_Z"
    messages = json.loads(row["messages_json"])
    assert [message["code"] for message in messages] == ["E_Z", "E_A"]
    assert all(message["severity"] == "error" for message in messages)
    assert json.loads(row["payload_json"]) == dict(raw.payload)
    assert row["attempts"] == 1
    assert row["status"] == "open"
    assert row["created_at"] == T2
    assert row["last_attempt_at"] == T2


def test_re_quarantining_a_replayed_entry_reopens_it(conn) -> None:
    row = reopen_replayed(conn)

    assert row["status"] == "open"
    assert row["attempts"] == 2
    assert row["batch_id"] == "b2"
    assert row["run_id"] == "r2"
    assert row["last_attempt_at"] == T2


@pytest.mark.xfail(
    strict=True,
    reason=(
        "record() moves a replayed row back to 'open' but leaves resolved_at and "
        "resolution_run_id from the previous resolution, so an open row can carry a "
        "stale resolution"
    ),
)
def test_a_reopened_entry_does_not_carry_stale_resolution_metadata(conn) -> None:
    row = reopen_replayed(conn)
    assert row["resolved_at"] is None
    assert row["resolution_run_id"] is None


def test_re_quarantining_a_discarded_entry_keeps_it_discarded(conn) -> None:
    raw = raw_order("O1")
    record(conn, raw, [issue("E_BAD_AMOUNT")], batch="b1", run="r1", now=T0)
    quarantine.mark_resolved(
        conn, entries(conn)[0]["quarantine_id"], "discarded", "operator", now=T1
    )

    row = record(conn, raw, [issue("E_BAD_AMOUNT")], batch="b2", run="r2", now=T2)

    assert row["status"] == "discarded"
    assert row["attempts"] == 2
    assert row["batch_id"] == "b2"
    assert row["run_id"] == "r2"
    assert row["last_attempt_at"] == T2


def test_known_bad_hashes_includes_open_and_discarded_but_not_replayed(conn) -> None:
    open_row = record(conn, raw_order("O1"), now=T0)
    discarded = record(conn, raw_order("O2"), now=T0)
    replayed = record(conn, raw_order("O3"), now=T0)
    quarantine.mark_resolved(
        conn, discarded["quarantine_id"], "discarded", "operator", now=T1
    )
    quarantine.mark_resolved(
        conn, replayed["quarantine_id"], "replayed", "r-replay", now=T2
    )

    assert quarantine.known_bad_hashes(conn, PIPELINE, "orders") == {
        open_row["content_hash"],
        discarded["content_hash"],
    }
    assert open_row["content_hash"] not in quarantine.known_bad_hashes(
        conn, OTHER_PIPELINE, "orders"
    )
    assert open_row["content_hash"] not in quarantine.known_bad_hashes(
        conn, PIPELINE, "customers"
    )


@pytest.mark.parametrize("status", ["open", "pending", "", "DISCARDED"])
def test_mark_resolved_rejects_invalid_status_without_writing(
    conn, status: str
) -> None:
    row = record(conn, raw_order("O1"), now=T0)

    with pytest.raises(ValueError):
        quarantine.mark_resolved(conn, row["quarantine_id"], status, "r2", now=T1)

    after = entry(conn, row["quarantine_id"])
    assert after["status"] == "open"
    assert after["resolved_at"] is None
    assert after["resolution_run_id"] is None
    assert after["attempts"] == 1


def test_mark_resolved_records_the_resolution(conn) -> None:
    row = record(conn, raw_order("O1"), now=T0)

    quarantine.mark_resolved(
        conn, row["quarantine_id"], "discarded", "operator-1", now=T2
    )

    after = entry(conn, row["quarantine_id"])
    assert after["status"] == "discarded"
    assert after["resolved_at"] == T2
    assert after["resolution_run_id"] == "operator-1"


def test_bump_failure_increments_attempts_and_replaces_failure_metadata(conn) -> None:
    row = record(conn, raw_order("O1"), [issue("E_ONE")], batch="b1", run="r1", now=T0)

    quarantine.bump_failure(
        conn, row["quarantine_id"], [issue("E_TWO"), issue("E_ONE")], now=T1
    )
    row = entry(conn, row["quarantine_id"])
    assert row["attempts"] == 2
    assert row["last_attempt_at"] == T1
    assert row["error_codes"] == "E_ONE,E_TWO"
    assert {message["code"] for message in json.loads(row["messages_json"])} == {
        "E_ONE",
        "E_TWO",
    }
    assert row["status"] == "open"
    assert row["batch_id"] == "b1"
    assert row["run_id"] == "r1"
    assert row["created_at"] == T0

    quarantine.bump_failure(conn, row["quarantine_id"], [issue("E_ONE")], now=T2)
    row = entry(conn, row["quarantine_id"])
    assert row["attempts"] == 3
    assert row["last_attempt_at"] == T2
    assert row["error_codes"] == "E_ONE"


def test_start_run_creates_the_run_and_the_lease(conn) -> None:
    handle = start(conn)

    lease = runlog.lease_status(conn, PIPELINE)
    assert lease["run_id"] == handle.run_id
    assert lease["fence"] == 1
    assert lease["lease_expires_at"] > lease["acquired_at"]

    run = runlog.current_run(conn, handle.run_id)
    assert run["pipeline"] == PIPELINE
    assert run["mode"] == "incremental"
    assert run["status"] == "running"
    assert run["error"] is None
    assert run["finished_at"] is None
    assert (
        run["rows_extracted"],
        run["rows_loaded"],
        run["rows_quarantined"],
        run["rows_skipped"],
        run["batches"],
    ) == (0, 0, 0, 0, 0)
    assert run["started_at"] == handle.started_at


def test_start_run_refuses_a_live_lease_without_changing_state(conn) -> None:
    first = start(conn, lease_seconds=300)
    lock_before = dict(runlog.lease_status(conn, PIPELINE))

    with pytest.raises(runlog.PipelineBusy):
        start(conn, lease_seconds=60)

    lock_after = runlog.lease_status(conn, PIPELINE)
    assert lock_after["run_id"] == first.run_id
    assert lock_after["fence"] == lock_before["fence"]
    assert lock_after["lease_expires_at"] == lock_before["lease_expires_at"]
    assert len(runlog.recent_runs(conn, PIPELINE)) == 1
    assert runlog.current_run(conn, first.run_id)["status"] == "running"


def test_takeover_of_an_expired_lease_fences_the_previous_owner(conn) -> None:
    stale = start(conn, lease_seconds=0)
    expire(conn)
    current = start(conn, lease_seconds=300)

    assert current.fence == stale.fence + 1
    lease = runlog.lease_status(conn, PIPELINE)
    assert (lease["run_id"], lease["fence"]) == (current.run_id, current.fence)

    stale_run = runlog.current_run(conn, stale.run_id)
    assert stale_run["status"] == "aborted"
    assert "orphaned" in stale_run["error"]
    assert runlog.current_run(conn, current.run_id)["status"] == "running"
    assert {row["run_id"] for row in runlog.recent_runs(conn, PIPELINE, limit=10)} == {
        stale.run_id,
        current.run_id,
    }


def test_a_stale_writer_cannot_renew_progress_or_finalise(conn) -> None:
    stale = start(conn, lease_seconds=0)
    expire(conn)
    current = start(conn, lease_seconds=300)
    lease_before = dict(runlog.lease_status(conn, PIPELINE))
    stale_run_before = dict(runlog.current_run(conn, stale.run_id))

    with pytest.raises(runlog.LeaseLost):
        runlog.assert_lease(conn, stale, 600)
    assert runlog.hold_lease(conn, stale, 600) is False

    with db.transaction(conn):
        runlog.record_batch_progress(conn, stale, 99, 99, 99, 99)

    stale_run = runlog.current_run(conn, stale.run_id)
    assert (
        stale_run["rows_extracted"],
        stale_run["rows_loaded"],
        stale_run["rows_quarantined"],
        stale_run["rows_skipped"],
        stale_run["batches"],
    ) == (0, 0, 0, 0, 0)
    assert (
        runlog.lease_status(conn, PIPELINE)["lease_expires_at"]
        == lease_before["lease_expires_at"]
    )

    with db.transaction(conn):
        assert runlog.finish_run(conn, stale, "succeeded") is False

    stale_run = runlog.current_run(conn, stale.run_id)
    assert stale_run["status"] == "aborted"
    assert stale_run["error"] == stale_run_before["error"]
    assert runlog.current_run(conn, current.run_id)["status"] == "running"
    lease = runlog.lease_status(conn, PIPELINE)
    assert (lease["run_id"], lease["fence"]) == (current.run_id, current.fence)


def test_close_run_after_the_lock_moves_raises_and_leaves_the_old_run_intact(
    conn,
) -> None:
    stale = start(conn, lease_seconds=300)

    # Move the lease to another fence without aborting the stale run, so the
    # superseded check - not the aborted status - is what has to stop the finalisation.
    with db.transaction(conn):
        conn.execute(
            "UPDATE etl_lock SET run_id = ?, fence = fence + 1, lease_expires_at = ? "
            "WHERE pipeline = ?",
            ("run-new", "2026-01-05T13:00:00.000000Z", PIPELINE),
        )
    stale_run_before = dict(runlog.current_run(conn, stale.run_id))
    lease_before = dict(runlog.lease_status(conn, PIPELINE))

    with db.transaction(conn):
        assert runlog.finish_run(conn, stale, "succeeded") is False

    with pytest.raises(runlog.LeaseLost):
        runlog.close_run(conn, stale, "succeeded")

    assert dict(runlog.current_run(conn, stale.run_id)) == stale_run_before
    assert dict(runlog.lease_status(conn, PIPELINE)) == lease_before


def test_finish_run_finalises_and_releases_the_lease(conn) -> None:
    handle = start(conn)

    with db.transaction(conn):
        assert runlog.finish_run(conn, handle, "succeeded") is True

    run = runlog.current_run(conn, handle.run_id)
    assert run["status"] == "succeeded"
    assert run["finished_at"] == run["heartbeat_at"]
    assert run["error"] is None
    assert runlog.lease_status(conn, PIPELINE) is None


def test_close_run_finalises_a_live_run(conn) -> None:
    handle = start(conn)

    with db.transaction(conn):
        runlog.close_run(conn, handle, "failed", error="boom")

    run = runlog.current_run(conn, handle.run_id)
    assert run["status"] == "failed"
    assert run["error"] == "boom"
    assert run["finished_at"] is not None
    assert runlog.lease_status(conn, PIPELINE) is None


def test_finish_run_rejects_an_invalid_terminal_status_and_keeps_the_lease(
    conn,
) -> None:
    handle = start(conn)

    with db.transaction(conn), pytest.raises(sqlite3.IntegrityError):
        runlog.finish_run(conn, handle, "bogus")

    run = runlog.current_run(conn, handle.run_id)
    assert run["status"] == "running"
    assert run["finished_at"] is None
    lease = runlog.lease_status(conn, PIPELINE)
    assert (lease["run_id"], lease["fence"]) == (handle.run_id, handle.fence)


def test_record_batch_progress_accumulates_counters_for_the_owner(conn) -> None:
    handle = start(conn)

    with db.transaction(conn):
        runlog.record_batch_progress(conn, handle, 10, 7, 2, 1)
        runlog.record_batch_progress(conn, handle, 5, 3, 0, 2)

    run = runlog.current_run(conn, handle.run_id)
    assert (
        run["rows_extracted"],
        run["rows_loaded"],
        run["rows_quarantined"],
        run["rows_skipped"],
        run["batches"],
    ) == (15, 10, 2, 3, 2)
    assert run["heartbeat_at"] is not None


def test_recent_runs_are_newest_first_with_tie_break_and_limit(conn) -> None:
    insert_run(conn, "r-old", PIPELINE, T0)
    insert_run(conn, "r-mid-1", PIPELINE, T1)
    insert_run(conn, "r-mid-2", PIPELINE, T1)
    insert_run(conn, "r-new", PIPELINE, T2)
    insert_run(conn, "r-other", OTHER_PIPELINE, T3)

    assert [row["run_id"] for row in runlog.recent_runs(conn, PIPELINE, limit=10)] == [
        "r-new",
        "r-mid-2",
        "r-mid-1",
        "r-old",
    ]
    assert [row["run_id"] for row in runlog.recent_runs(conn, PIPELINE, limit=2)] == [
        "r-new",
        "r-mid-2",
    ]
    assert [row["run_id"] for row in runlog.recent_runs(conn, None, limit=10)] == [
        "r-other",
        "r-new",
        "r-mid-2",
        "r-mid-1",
        "r-old",
    ]

"""Run lifecycle and the pipeline lease.

Three failure modes are handled here:

* **Concurrent runs.** A lease row makes a second process fail fast instead of
  interleaving writes. The lease carries an expiry so a ``SIGKILL``-ed process cannot
  wedge the pipeline forever.
* **Orphaned runs.** A run that never reached a terminal state is closed as ``aborted``
  when the next run takes over the lease, so ``status`` never shows a permanent ghost.
* **Stale writers.** Every takeover increments a fencing token on the lease. A writer
  whose lease was taken over can no longer renew, write or finalise anything: its
  conditional statements match zero rows and it raises :class:`LeaseLost`. Without the
  fence a slow run whose lease expired would keep writing, and would delete the new
  owner's lock when it finished.
"""

from __future__ import annotations

import os
import socket
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import timedelta

from .timeutil import utcnow, utcnow_iso

DEFAULT_LEASE_SECONDS = 300


class PipelineBusy(RuntimeError):
    """Another live run owns the pipeline lease."""


class LeaseLost(RuntimeError):
    """This run's lease was taken over; it must stop without writing anything."""


@dataclass(frozen=True)
class RunHandle:
    run_id: str
    pipeline: str
    mode: str
    started_at: str
    fence: int = 0


def new_run_id() -> str:
    stamp = utcnow().strftime("%Y%m%dT%H%M%SZ")
    return f"run-{stamp}-{uuid.uuid4().hex[:8]}"


def _expiry(lease_seconds: int) -> str:
    return (utcnow() + timedelta(seconds=lease_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def start_run(
    conn: sqlite3.Connection,
    pipeline: str,
    mode: str = "incremental",
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> RunHandle:
    """Create the run row and take the lease in one transaction.

    Taking over an expired lease bumps ``fence``, which is what fences out the previous
    owner. A live lease raises :class:`PipelineBusy` and changes nothing.
    """
    run_id = new_run_id()
    now = utcnow_iso()
    expires = _expiry(lease_seconds)

    lock = conn.execute(
        "SELECT run_id, lease_expires_at, fence FROM etl_lock WHERE pipeline = ?", (pipeline,)
    ).fetchone()
    if lock is not None and lock["lease_expires_at"] > now:
        raise PipelineBusy(
            f"pipeline {pipeline!r} is leased by run {lock['run_id']} until {lock['lease_expires_at']}"
        )
    fence = (lock["fence"] if lock is not None else 0) + 1

    conn.execute(
        "UPDATE etl_run SET status = 'aborted', finished_at = ?, "
        "error = COALESCE(error, 'orphaned: process did not reach a terminal state') "
        "WHERE pipeline = ? AND status = 'running' AND run_id <> ?",
        (now, pipeline, run_id),
    )
    conn.execute(
        "INSERT INTO etl_lock (pipeline, run_id, acquired_at, lease_expires_at, fence) "
        "VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT (pipeline) DO UPDATE SET run_id = excluded.run_id, "
        "acquired_at = excluded.acquired_at, lease_expires_at = excluded.lease_expires_at, "
        "fence = excluded.fence",
        (pipeline, run_id, now, expires, fence),
    )
    conn.execute(
        "INSERT INTO etl_run (run_id, pipeline, mode, status, started_at, heartbeat_at, pid, host) "
        "VALUES (?, ?, ?, 'running', ?, ?, ?, ?)",
        (run_id, pipeline, mode, now, now, os.getpid(), socket.gethostname()),
    )
    return RunHandle(run_id=run_id, pipeline=pipeline, mode=mode, started_at=now, fence=fence)


def hold_lease(
    conn: sqlite3.Connection, handle: RunHandle, lease_seconds: int = DEFAULT_LEASE_SECONDS
) -> bool:
    """Renew the lease and confirm ownership in one conditional statement.

    Returns ``False`` when the lease now belongs to another run, which is the only
    reliable signal that this writer has been fenced out.
    """
    cursor = conn.execute(
        "UPDATE etl_lock SET lease_expires_at = ? "
        "WHERE pipeline = ? AND run_id = ? AND fence = ?",
        (_expiry(lease_seconds), handle.pipeline, handle.run_id, handle.fence),
    )
    return cursor.rowcount == 1


def assert_lease(
    conn: sqlite3.Connection, handle: RunHandle, lease_seconds: int = DEFAULT_LEASE_SECONDS
) -> None:
    """Fence + bounded renewal, called at the top of every write transaction."""
    if not hold_lease(conn, handle, lease_seconds):
        raise LeaseLost(
            f"run {handle.run_id} no longer owns pipeline {handle.pipeline!r}: "
            "another run took over the lease"
        )


def finish_run(
    conn: sqlite3.Connection, handle: RunHandle, status: str, error: str | None = None
) -> bool:
    """Close the run if this process still owns the lease.

    Returns ``False`` when a takeover happened. Nothing is written in that case: the new
    owner has already marked this run ``aborted`` and owns the lock row, so updating
    either would rewrite another run's state.
    """
    lock = conn.execute(
        "SELECT run_id, fence FROM etl_lock WHERE pipeline = ?", (handle.pipeline,)
    ).fetchone()
    superseded = lock is not None and (
        lock["run_id"] != handle.run_id or lock["fence"] != handle.fence
    )
    if superseded:
        return False

    now = utcnow_iso()
    cursor = conn.execute(
        "UPDATE etl_run SET status = ?, finished_at = ?, heartbeat_at = ?, error = ? "
        "WHERE run_id = ? AND status = 'running'",
        (status, now, now, error, handle.run_id),
    )
    conn.execute(
        "DELETE FROM etl_lock WHERE pipeline = ? AND run_id = ? AND fence = ?",
        (handle.pipeline, handle.run_id, handle.fence),
    )
    return cursor.rowcount == 1


def close_run(
    conn: sqlite3.Connection, handle: RunHandle, status: str, error: str | None = None
) -> None:
    """Finalise the run, refusing to report success after a takeover.

    ``finish_run`` returns ``False`` when another run owns the lease. A caller that
    ignores that value reports success and exits ``0`` while the run row says
    ``aborted`` - a false success. Success paths must come through here instead.
    """
    if not finish_run(conn, handle, status, error):
        raise LeaseLost(
            f"run {handle.run_id} no longer owns pipeline {handle.pipeline!r}: "
            "another run took over before it could be finalised"
        )


def record_batch_progress(
    conn: sqlite3.Connection,
    handle: RunHandle,
    extracted: int,
    loaded: int,
    quarantined: int,
    skipped: int,
) -> None:
    """Persist per-batch counters inside the batch transaction.

    A run killed mid-flight then reports exactly the work it committed, and its counters
    stay consistent with the batch ledger. The statement is fenced on the lease row, so
    a superseded writer cannot inflate a run that was already closed.
    """
    conn.execute(
        "UPDATE etl_run SET rows_extracted = rows_extracted + ?, rows_loaded = rows_loaded + ?, "
        "rows_quarantined = rows_quarantined + ?, rows_skipped = rows_skipped + ?, "
        "batches = batches + 1, heartbeat_at = ? "
        "WHERE run_id = ? AND EXISTS ("
        "    SELECT 1 FROM etl_lock WHERE pipeline = ? AND run_id = ? AND fence = ?"
        ")",
        (
            extracted,
            loaded,
            quarantined,
            skipped,
            utcnow_iso(),
            handle.run_id,
            handle.pipeline,
            handle.run_id,
            handle.fence,
        ),
    )


def current_run(conn: sqlite3.Connection, run_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM etl_run WHERE run_id = ?", (run_id,)).fetchone()


def recent_runs(conn: sqlite3.Connection, pipeline: str | None = None, limit: int = 10) -> list[sqlite3.Row]:
    if pipeline:
        return list(
            conn.execute(
                "SELECT * FROM etl_run WHERE pipeline = ? ORDER BY started_at DESC, rowid DESC LIMIT ?",
                (pipeline, limit),
            )
        )
    return list(
        conn.execute("SELECT * FROM etl_run ORDER BY started_at DESC, rowid DESC LIMIT ?", (limit,))
    )


def lease_status(conn: sqlite3.Connection, pipeline: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM etl_lock WHERE pipeline = ?", (pipeline,)).fetchone()

"""Run lifecycle and the pipeline lease.

Two failure modes are handled here:

* **Concurrent runs.** A lease row makes a second process fail fast instead of
  interleaving writes. The lease carries an expiry so a ``SIGKILL``-ed process
  cannot wedge the pipeline forever.
* **Orphaned runs.** A run that never reached a terminal state is closed as
  ``aborted`` when the next run takes over the lease, so ``status`` never shows a
  permanently "running" ghost.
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


@dataclass(frozen=True)
class RunHandle:
    run_id: str
    pipeline: str
    mode: str
    started_at: str


def new_run_id() -> str:
    stamp = utcnow().strftime("%Y%m%dT%H%M%SZ")
    return f"run-{stamp}-{uuid.uuid4().hex[:8]}"


def start_run(
    conn: sqlite3.Connection,
    pipeline: str,
    mode: str = "incremental",
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> RunHandle:
    """Create the run row and take the lease in one transaction."""
    run_id = new_run_id()
    now = utcnow_iso()
    expires = (utcnow() + timedelta(seconds=lease_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

    lock = conn.execute("SELECT run_id, lease_expires_at FROM etl_lock WHERE pipeline = ?", (pipeline,)).fetchone()
    if lock is not None and lock["lease_expires_at"] > now:
        raise PipelineBusy(
            f"pipeline {pipeline!r} is leased by run {lock['run_id']} until {lock['lease_expires_at']}"
        )

    conn.execute(
        "UPDATE etl_run SET status = 'aborted', finished_at = ?, "
        "error = COALESCE(error, 'orphaned: process did not reach a terminal state') "
        "WHERE pipeline = ? AND status = 'running' AND run_id <> ?",
        (now, pipeline, run_id),
    )
    conn.execute(
        "INSERT INTO etl_lock (pipeline, run_id, acquired_at, lease_expires_at) VALUES (?, ?, ?, ?) "
        "ON CONFLICT (pipeline) DO UPDATE SET run_id = excluded.run_id, "
        "acquired_at = excluded.acquired_at, lease_expires_at = excluded.lease_expires_at",
        (pipeline, run_id, now, expires),
    )
    conn.execute(
        "INSERT INTO etl_run (run_id, pipeline, mode, status, started_at, heartbeat_at, pid, host) "
        "VALUES (?, ?, ?, 'running', ?, ?, ?, ?)",
        (run_id, pipeline, mode, now, now, os.getpid(), socket.gethostname()),
    )
    return RunHandle(run_id=run_id, pipeline=pipeline, mode=mode, started_at=now)


def finish_run(
    conn: sqlite3.Connection,
    run_id: str,
    pipeline: str,
    status: str,
    error: str | None = None,
) -> None:
    conn.execute(
        "UPDATE etl_run SET status = ?, finished_at = ?, heartbeat_at = ?, error = ? WHERE run_id = ?",
        (status, utcnow_iso(), utcnow_iso(), error, run_id),
    )
    conn.execute("DELETE FROM etl_lock WHERE pipeline = ? AND run_id = ?", (pipeline, run_id))


def record_batch_progress(
    conn: sqlite3.Connection,
    run_id: str,
    extracted: int,
    loaded: int,
    quarantined: int,
    skipped: int,
) -> None:
    """Persist per-batch counters inside the batch transaction.

    A run killed mid-flight then reports exactly the work it committed, and its
    counters stay consistent with the batch ledger.
    """
    conn.execute(
        "UPDATE etl_run SET rows_extracted = rows_extracted + ?, rows_loaded = rows_loaded + ?, "
        "rows_quarantined = rows_quarantined + ?, rows_skipped = rows_skipped + ?, "
        "batches = batches + 1, heartbeat_at = ? WHERE run_id = ?",
        (extracted, loaded, quarantined, skipped, utcnow_iso(), run_id),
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

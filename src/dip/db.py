"""SQLite connection management and the transaction primitive everything else uses.

Two decisions matter for crash safety:

* ``isolation_level=None`` puts the driver in autocommit mode so this module owns
  ``BEGIN``/``COMMIT`` explicitly. Nothing is ever committed implicitly.
* ``synchronous=FULL`` in WAL mode means a ``COMMIT`` is durable on disk before it
  returns. A process killed after ``COMMIT`` loses nothing; a process killed before
  ``COMMIT`` loses exactly the open transaction and nothing else.
"""

from __future__ import annotations

import contextlib
import os
import sqlite3
from pathlib import Path
from typing import Iterator

BUSY_TIMEOUT_MS = 10_000


def is_database_file(path: str | Path, db_path: str | Path) -> bool:
    """True when writing ``path`` would write over the database or its sidecars.

    Compares resolved paths and, for files that exist, inodes, so ``./``, ``..``,
    symlinks and hard links are all caught.
    """
    target = Path(path)
    # SQLite names the sidecars after a symlink's target, not after the link.
    real = os.path.realpath(db_path)
    for suffix in ("", "-wal", "-shm", "-journal"):
        own = Path(f"{real}{suffix}")
        if os.path.realpath(target) == os.path.realpath(own):
            return True
        if target.exists() and own.exists() and os.path.samefile(target, own):
            return True
    return False


def connect(path: str | Path) -> sqlite3.Connection:
    """Open a connection with the pragmas this toolkit depends on."""
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), isolation_level=None, timeout=BUSY_TIMEOUT_MS / 1000)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = FULL")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


@contextlib.contextmanager
def transaction(conn: sqlite3.Connection, immediate: bool = True) -> Iterator[sqlite3.Connection]:
    """Run a block as one atomic unit.

    ``BEGIN IMMEDIATE`` takes the write lock up front, so two pipelines cannot both
    believe they own the same batch window. Nesting is rejected loudly: a silent
    nested transaction would break the "one commit per batch" invariant that the
    checkpoint protocol relies on.
    """
    if conn.in_transaction:
        raise RuntimeError("nested transaction rejected: commit the outer batch first")
    conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")


def query(conn: sqlite3.Connection, sql: str, params: tuple | list = ()) -> list[sqlite3.Row]:
    return list(conn.execute(sql, params))


def scalar(conn: sqlite3.Connection, sql: str, params: tuple | list = ()) -> object:
    row = conn.execute(sql, params).fetchone()
    return None if row is None else row[0]

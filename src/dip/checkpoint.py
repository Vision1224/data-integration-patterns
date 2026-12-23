"""Checkpoint (high-water mark) reads and writes.

The write happens **inside** the batch transaction, next to the data it describes.
That is the whole trick: the watermark can never advance past data that did not
commit, and data can never commit without the watermark advancing. A crash therefore
leaves a consistent pair, and the retry re-processes only what was not committed.
"""

from __future__ import annotations

import sqlite3

from .extract import Watermark
from .timeutil import utcnow_iso

READ_SQL = (
    "SELECT watermark_ts, watermark_key, rows_committed, batches, version "
    "FROM etl_checkpoint WHERE pipeline = ? AND entity = ?"
)

UPSERT_SQL = """
INSERT INTO etl_checkpoint (
    pipeline, entity, watermark_ts, watermark_key, rows_committed, batches,
    updated_at, run_id, version
) VALUES (?, ?, ?, ?, ?, 1, ?, ?, 1)
ON CONFLICT (pipeline, entity) DO UPDATE SET
    watermark_ts   = excluded.watermark_ts,
    watermark_key  = excluded.watermark_key,
    rows_committed = etl_checkpoint.rows_committed + excluded.rows_committed,
    batches        = etl_checkpoint.batches + 1,
    updated_at     = excluded.updated_at,
    run_id         = excluded.run_id,
    version        = etl_checkpoint.version + 1
"""


def read(conn: sqlite3.Connection, pipeline: str, entity: str) -> Watermark:
    row = conn.execute(READ_SQL, (pipeline, entity)).fetchone()
    if row is None:
        return Watermark()
    return Watermark(ts=row["watermark_ts"] or "", key=row["watermark_key"] or "")


def read_row(conn: sqlite3.Connection, pipeline: str, entity: str) -> sqlite3.Row | None:
    return conn.execute(READ_SQL, (pipeline, entity)).fetchone()


def advance(
    conn: sqlite3.Connection,
    pipeline: str,
    entity: str,
    watermark: Watermark,
    run_id: str,
    rows_committed: int,
) -> bool:
    """Advance the watermark. Never moves backwards; returns True when it moved."""
    current = read(conn, pipeline, entity)
    if watermark.as_tuple() < current.as_tuple():
        return False
    conn.execute(
        UPSERT_SQL,
        (
            pipeline,
            entity,
            watermark.ts,
            watermark.key,
            rows_committed,
            utcnow_iso(),
            run_id,
        ),
    )
    return True


def reset(conn: sqlite3.Connection, pipeline: str, entity: str | None = None) -> int:
    """Clear the watermark so the next run re-reads the whole feed.

    Only for disaster recovery: the batch ledger still prevents already-applied
    batches from being applied twice.
    """
    if entity is None:
        cursor = conn.execute("DELETE FROM etl_checkpoint WHERE pipeline = ?", (pipeline,))
    else:
        cursor = conn.execute(
            "DELETE FROM etl_checkpoint WHERE pipeline = ? AND entity = ?", (pipeline, entity)
        )
    return cursor.rowcount

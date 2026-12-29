"""Quarantine: the durable holding area for rejected records.

A rejected record is not deleted and not silently dropped. It keeps its full source
payload, the error codes that rejected it and the run that saw it, so the record can
be explained, exported, repaired and replayed.

Quarantine rows are unique on ``(pipeline, entity, content_hash)``. A feed that keeps
delivering the same broken record therefore occupies one row with a rising
``attempts`` counter instead of growing without bound.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import Iterable

from .entities import BY_NAME
from .models import Issue, RawRow, content_hash
from .timeutil import utcnow_iso

INSERT_SQL = """
INSERT INTO etl_quarantine (
    pipeline, entity, batch_id, run_id, source_file, source_row, natural_key,
    error_codes, messages_json, payload_json, content_hash, status, attempts,
    created_at, last_attempt_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', 1, ?, ?)
ON CONFLICT (pipeline, entity, content_hash) DO UPDATE SET
    attempts        = etl_quarantine.attempts + 1,
    last_attempt_at = excluded.last_attempt_at,
    error_codes     = excluded.error_codes,
    messages_json   = excluded.messages_json,
    batch_id        = excluded.batch_id,
    run_id          = excluded.run_id,
    status          = CASE WHEN etl_quarantine.status = 'discarded'
                           THEN 'discarded' ELSE 'open' END,
    resolved_at     = CASE WHEN etl_quarantine.status = 'replayed'
                           THEN NULL ELSE etl_quarantine.resolved_at END,
    resolution_run_id = CASE WHEN etl_quarantine.status = 'replayed'
                             THEN NULL ELSE etl_quarantine.resolution_run_id END
"""


@dataclass(frozen=True)
class QuarantineEntry:
    quarantine_id: int
    entity: str
    natural_key: str
    error_codes: list[str]
    messages: list[dict]
    payload: dict[str, str]
    attempts: int
    status: str
    source_file: str | None
    source_row: int | None


def record(
    conn: sqlite3.Connection,
    pipeline: str,
    raw: RawRow,
    issues: Iterable[Issue],
    batch_id: str,
    run_id: str,
    now: str | None = None,
) -> None:
    issues = list(issues)
    payload_json = json.dumps(dict(raw.payload), sort_keys=True, ensure_ascii=False)
    conn.execute(
        INSERT_SQL,
        (
            pipeline,
            raw.entity,
            batch_id,
            run_id,
            raw.source_file,
            raw.source_row,
            raw.natural_key(BY_NAME[raw.entity].natural_key),
            ",".join(sorted({issue.code for issue in issues})),
            json.dumps([issue.as_dict() for issue in issues], ensure_ascii=False),
            payload_json,
            content_hash(dict(raw.payload)),
            now or utcnow_iso(),
            now or utcnow_iso(),
        ),
    )


def known_bad_hashes(conn: sqlite3.Connection, pipeline: str, entity: str) -> set[str]:
    """Content hashes of records already rejected or discarded.

    Extraction skips these: retrying a record the pipeline has already judged bad
    wastes work and inflates counters. Repair is explicit - fix the source (which
    changes the hash) or replay from quarantine.
    """
    rows = conn.execute(
        "SELECT content_hash FROM etl_quarantine "
        "WHERE pipeline = ? AND entity = ? AND status IN ('open', 'discarded')",
        (pipeline, entity),
    )
    return {row["content_hash"] for row in rows}


def open_entries(
    conn: sqlite3.Connection, pipeline: str, entity: str | None = None, limit: int | None = None
) -> list[QuarantineEntry]:
    sql = (
        "SELECT * FROM etl_quarantine WHERE pipeline = ? AND status = 'open'"
    )
    params: list[object] = [pipeline]
    if entity:
        sql += " AND entity = ?"
        params.append(entity)
    sql += " ORDER BY quarantine_id"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    return [_entry(row) for row in conn.execute(sql, params)]


def all_entries(
    conn: sqlite3.Connection,
    pipeline: str | None = None,
    status: str | None = None,
    limit: int | None = 50,
    entity: str | None = None,
) -> list[QuarantineEntry]:
    sql = "SELECT * FROM etl_quarantine WHERE 1 = 1"
    params: list[object] = []
    if pipeline:
        sql += " AND pipeline = ?"
        params.append(pipeline)
    if status:
        sql += " AND status = ?"
        params.append(status)
    if entity:
        sql += " AND entity = ?"
        params.append(entity)
    sql += " ORDER BY quarantine_id DESC"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    return [_entry(row) for row in conn.execute(sql, params)]


def _entry(row: sqlite3.Row) -> QuarantineEntry:
    return QuarantineEntry(
        quarantine_id=row["quarantine_id"],
        entity=row["entity"],
        natural_key=row["natural_key"] or "",
        error_codes=[code for code in (row["error_codes"] or "").split(",") if code],
        messages=json.loads(row["messages_json"]),
        payload=json.loads(row["payload_json"]),
        attempts=row["attempts"],
        status=row["status"],
        source_file=row["source_file"],
        source_row=row["source_row"],
    )


def mark_resolved(
    conn: sqlite3.Connection,
    quarantine_id: int,
    status: str,
    run_id: str,
    now: str | None = None,
) -> None:
    if status not in ("replayed", "discarded"):
        raise ValueError(f"invalid resolution status {status!r}")
    conn.execute(
        "UPDATE etl_quarantine SET status = ?, resolved_at = ?, resolution_run_id = ? "
        "WHERE quarantine_id = ?",
        (status, now or utcnow_iso(), run_id, quarantine_id),
    )


def bump_failure(
    conn: sqlite3.Connection, quarantine_id: int, issues: Iterable[Issue], now: str | None = None
) -> None:
    issues = list(issues)
    conn.execute(
        "UPDATE etl_quarantine SET attempts = attempts + 1, last_attempt_at = ?, "
        "error_codes = ?, messages_json = ? WHERE quarantine_id = ?",
        (
            now or utcnow_iso(),
            ",".join(sorted({issue.code for issue in issues})),
            json.dumps([issue.as_dict() for issue in issues], ensure_ascii=False),
            quarantine_id,
        ),
    )


def counts(conn: sqlite3.Connection, pipeline: str | None = None) -> dict[str, int]:
    sql = "SELECT status, COUNT(*) AS n FROM etl_quarantine"
    params: tuple = ()
    if pipeline:
        sql += " WHERE pipeline = ?"
        params = (pipeline,)
    sql += " GROUP BY status"
    return {row["status"]: row["n"] for row in conn.execute(sql, params)}

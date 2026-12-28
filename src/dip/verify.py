"""Verification: prove the warehouse is internally consistent.

These checks are the difference between "the pipeline exited 0" and "the data is
right". They are deliberately independent of the loader: they re-read the ledger, the
landing zone and the curated tables and reconcile them, so a bug in the write path
shows up here rather than in production.

Every extracted row must be accounted for exactly once as *loaded*, *quarantined* or
*skipped*. If the accounting does not balance, something was lost or double-written.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass

from .entities import SPECS
from .models import batch_checksum
from .timeutil import parse_ts

INFORMATIONAL = "informational"


@dataclass
class Check:
    name: str
    ok: bool
    detail: str
    kind: str = "integrity"

    def as_dict(self) -> dict[str, object]:
        return {"name": self.name, "ok": self.ok, "detail": self.detail, "kind": self.kind}


def run_checks(conn: sqlite3.Connection, pipeline: str | None = None) -> list[Check]:
    checks: list[Check] = [
        _integrity(conn),
        _schema_version(conn),
    ]
    for spec in SPECS:
        checks.append(_no_duplicates(conn, spec))
        checks.append(_landing_accounted(conn, spec, pipeline))
        checks.append(_ledger_balanced(conn, spec, pipeline))
        checks.append(_checksums(conn, spec, pipeline))
        checks.append(_checkpoint_current(conn, spec, pipeline))
        checks.append(_no_phantom_rows(conn, spec))
        checks.append(_every_key_resolved(conn, spec))
    checks.extend(
        [
            _orders_resolve(conn),
            _quarantine_linked(conn, pipeline),
            _open_quarantine(conn, pipeline),
            _no_stuck_runs(conn, pipeline),
        ]
    )
    return checks


def failures(checks: list[Check]) -> list[Check]:
    return [check for check in checks if not check.ok and check.kind != INFORMATIONAL]


# Every statement below keeps the pipeline filter inline so the SQL text is always a
# single literal: ``? IS NULL`` means "no filter". No statement is assembled at run time.

def _integrity(conn: sqlite3.Connection) -> Check:
    result = conn.execute("PRAGMA integrity_check").fetchone()[0]
    return Check("sqlite_integrity", result == "ok", f"PRAGMA integrity_check = {result}")


def _schema_version(conn: sqlite3.Connection) -> Check:
    from .schema import SCHEMA_VERSION

    row = conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()
    version = row[0] if row else None
    return Check(
        "schema_version",
        version == SCHEMA_VERSION,
        f"database schema version {version}, toolkit expects {SCHEMA_VERSION}",
    )


DUPLICATE_SQL = {
    "customers": "SELECT customer_id, COUNT(*) AS n FROM customers "
                 "GROUP BY customer_id HAVING n > 1",
    "orders": "SELECT order_id, COUNT(*) AS n FROM orders GROUP BY order_id HAVING n > 1",
}


def _no_duplicates(conn: sqlite3.Connection, spec) -> Check:
    rows = conn.execute(DUPLICATE_SQL[spec.name]).fetchall()
    detail = (
        f"{spec.target_table}: 0 duplicate natural keys"
        if not rows
        else f"{spec.target_table}: {len(rows)} duplicated natural keys, e.g. {rows[0][0]!r}"
    )
    return Check(f"no_duplicate_{spec.name}", not rows, detail)


def _landing_accounted(conn: sqlite3.Connection, spec, pipeline: str | None) -> Check:
    ledger = conn.execute(
        "SELECT COALESCE(SUM(row_count), 0) FROM etl_batch "
        "WHERE entity = ? AND (? IS NULL OR pipeline = ?)",
        (spec.name, pipeline, pipeline),
    ).fetchone()[0]
    landing = conn.execute(
        "SELECT COUNT(*) FROM etl_landing WHERE entity = ?", (spec.name,)
    ).fetchone()[0]
    ok = ledger == landing
    return Check(
        f"landing_accounted_{spec.name}",
        ok,
        f"{spec.name}: landing rows {landing} == ledger row_count {ledger}",
    )


def _ledger_balanced(conn: sqlite3.Connection, spec, pipeline: str | None) -> Check:
    rows = conn.execute(
        "SELECT batch_id, row_count, loaded, quarantined, skipped FROM etl_batch "
        "WHERE entity = ? AND (? IS NULL OR pipeline = ?)",
        (spec.name, pipeline, pipeline),
    ).fetchall()
    broken = [
        row["batch_id"]
        for row in rows
        if row["row_count"] != row["loaded"] + row["quarantined"] + row["skipped"]
    ]
    detail = (
        f"{spec.name}: {len(rows)} batches, every row counted exactly once"
        if not broken
        else f"{spec.name}: {len(broken)} unbalanced batches, e.g. {broken[0]}"
    )
    return Check(f"ledger_balanced_{spec.name}", not broken, detail)


def _checksums(conn: sqlite3.Connection, spec, pipeline: str | None) -> Check:
    batches = conn.execute(
        "SELECT batch_id, checksum FROM etl_batch WHERE entity = ? AND (? IS NULL OR pipeline = ?)",
        (spec.name, pipeline, pipeline),
    ).fetchall()
    mismatched = []
    for batch in batches:
        rows = conn.execute(
            "SELECT source_row, content_hash FROM etl_landing WHERE batch_id = ?", (batch["batch_id"],)
        ).fetchall()
        recomputed = batch_checksum((row["source_row"], row["content_hash"]) for row in rows)
        if recomputed != batch["checksum"]:
            mismatched.append(batch["batch_id"])
    detail = (
        f"{spec.name}: {len(batches)} batch checksums recomputed from the landing zone"
        if not mismatched
        else f"{spec.name}: checksum mismatch in {mismatched[:3]}"
    )
    return Check(f"batch_checksums_{spec.name}", not mismatched, detail)


def _normalised_ts(value: object) -> str:
    text = "" if value is None else str(value)
    return parse_ts(text) or text


def _checkpoint_current(conn: sqlite3.Connection, spec, pipeline: str | None) -> Check:
    checkpoint = conn.execute(
        "SELECT watermark_ts, watermark_key FROM etl_checkpoint "
        "WHERE entity = ? AND (? IS NULL OR pipeline = ?)",
        (spec.name, pipeline, pipeline),
    ).fetchone()
    if checkpoint is None:
        return Check(
            f"checkpoint_current_{spec.name}",
            True,
            f"{spec.name}: no checkpoint yet (nothing committed)",
        )
    # Compare in Python, not with ORDER BY: a database written before timestamps kept
    # fractional seconds holds the legacy shorter form, which does not sort against the
    # current one even though it denotes the same instant.
    batches = conn.execute(
        "SELECT watermark_ts, watermark_key FROM etl_batch "
        "WHERE entity = ? AND watermark_ts IS NOT NULL AND (? IS NULL OR pipeline = ?)",
        (spec.name, pipeline, pipeline),
    ).fetchall()
    if not batches:
        return Check(f"checkpoint_current_{spec.name}", True, f"{spec.name}: no stream batches")
    cp = (_normalised_ts(checkpoint["watermark_ts"]), checkpoint["watermark_key"] or "")
    last = max(
        (_normalised_ts(row["watermark_ts"]), row["watermark_key"] or "") for row in batches
    )
    ok = cp >= last
    return Check(
        f"checkpoint_current_{spec.name}",
        ok,
        f"{spec.name}: checkpoint {cp[0]}@{cp[1]} vs last committed batch {last[0]}@{last[1]}",
    )


# Rows in a curated table that no landing row ever carried: phantom data.
PHANTOM_SQL = {
    "customers": (
        "SELECT COUNT(*) FROM customers c "
        "LEFT JOIN (SELECT DISTINCT natural_key FROM etl_landing WHERE entity = 'customers') l "
        "ON l.natural_key = c.customer_id WHERE l.natural_key IS NULL"
    ),
    "orders": (
        "SELECT COUNT(*) FROM orders o "
        "LEFT JOIN (SELECT DISTINCT natural_key FROM etl_landing WHERE entity = 'orders') l "
        "ON l.natural_key = o.order_id WHERE l.natural_key IS NULL"
    ),
}

# Source keys that ended up in neither the curated table nor the quarantine: lost data.
UNRESOLVED_SQL = {
    "customers": (
        "SELECT COUNT(*) FROM ("
        "  SELECT DISTINCT natural_key FROM etl_landing "
        "  WHERE entity = 'customers' AND natural_key <> ''"
        ") l "
        "LEFT JOIN customers c ON c.customer_id = l.natural_key "
        "LEFT JOIN (SELECT DISTINCT natural_key FROM etl_quarantine WHERE entity = 'customers') q "
        "ON q.natural_key = l.natural_key "
        "WHERE c.customer_id IS NULL AND q.natural_key IS NULL"
    ),
    "orders": (
        "SELECT COUNT(*) FROM ("
        "  SELECT DISTINCT natural_key FROM etl_landing "
        "  WHERE entity = 'orders' AND natural_key <> ''"
        ") l "
        "LEFT JOIN orders o ON o.order_id = l.natural_key "
        "LEFT JOIN (SELECT DISTINCT natural_key FROM etl_quarantine WHERE entity = 'orders') q "
        "ON q.natural_key = l.natural_key "
        "WHERE o.order_id IS NULL AND q.natural_key IS NULL"
    ),
}


def _no_phantom_rows(conn: sqlite3.Connection, spec) -> Check:
    count = conn.execute(PHANTOM_SQL[spec.name]).fetchone()[0]
    return Check(
        f"no_phantom_rows_{spec.name}",
        count == 0,
        f"{spec.name}: {count} curated rows with no landing record",
    )


def _every_key_resolved(conn: sqlite3.Connection, spec) -> Check:
    count = conn.execute(UNRESOLVED_SQL[spec.name]).fetchone()[0]
    return Check(
        f"every_source_key_resolved_{spec.name}",
        count == 0,
        f"{spec.name}: {count} source keys neither loaded nor quarantined",
    )


def _orders_resolve(conn: sqlite3.Connection) -> Check:
    orphans = conn.execute(
        "SELECT COUNT(*) FROM orders o "
        "LEFT JOIN customers c ON c.customer_id = o.customer_id WHERE c.customer_id IS NULL"
    ).fetchone()[0]
    return Check(
        "orders_reference_customers",
        orphans == 0,
        f"orders without a customer: {orphans}",
    )


def _quarantine_linked(conn: sqlite3.Connection, pipeline: str | None) -> Check:
    dangling = conn.execute(
        "SELECT COUNT(*) FROM etl_quarantine q LEFT JOIN etl_batch b ON b.batch_id = q.batch_id "
        "WHERE b.batch_id IS NULL AND (? IS NULL OR q.pipeline = ?)",
        (pipeline, pipeline),
    ).fetchone()[0]
    return Check(
        "quarantine_linked_to_batch",
        dangling == 0,
        f"quarantine rows without a batch: {dangling}",
    )


def _open_quarantine(conn: sqlite3.Connection, pipeline: str | None) -> Check:
    open_rows = conn.execute(
        "SELECT COUNT(*) FROM etl_quarantine WHERE status = 'open' AND (? IS NULL OR pipeline = ?)",
        (pipeline, pipeline),
    ).fetchone()[0]
    return Check(
        "quarantine_backlog",
        True,
        f"open quarantine records: {open_rows} (informational: review with 'dip quarantine list')",
        kind=INFORMATIONAL,
    )


def _no_stuck_runs(conn: sqlite3.Connection, pipeline: str | None) -> Check:
    running = conn.execute(
        "SELECT COUNT(*) FROM etl_run WHERE status = 'running' AND (? IS NULL OR pipeline = ?)",
        (pipeline, pipeline),
    ).fetchone()[0]
    return Check(
        "runs_not_stuck",
        True,
        f"runs still marked running: {running} (closed automatically by the next run)",
        kind=INFORMATIONAL,
    )


def report(conn: sqlite3.Connection, pipeline: str | None = None) -> dict[str, object]:
    checks = run_checks(conn, pipeline)
    failed = failures(checks)
    return {
        "ok": not failed,
        "checks": [check.as_dict() for check in checks],
        "failures": [check.name for check in failed],
    }

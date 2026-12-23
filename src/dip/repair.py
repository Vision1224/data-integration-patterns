"""Repair: re-validate quarantined records and load the ones that are now acceptable.

A quarantine is only useful if records can leave it. Replay re-runs the exact same
transform and validation rules against the stored payload, so a record is promoted
only when the *rules* now pass - typically because a missing parent arrived, or
because an operator fixed and re-delivered the source row.

Replay is a repair operation, not a stream advance: it never moves a checkpoint.
"""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3

from . import db, load, quarantine, runlog, schema, validate
from .entities import SPECS
from .models import Issue, LoadStats, StagedRecord, batch_checksum
from .pipeline import LEDGER_INSERT, LANDING_INSERT, raw_row_from_payload
from .timeutil import utcnow_iso
from .transform import TRANSFORMERS


def replay(
    conn: sqlite3.Connection, pipeline: str, entity: str | None = None
) -> dict[str, dict[str, int]]:
    schema.init_db(conn)
    with db.transaction(conn):
        handle = runlog.start_run(conn, pipeline, mode="replay")

    summary: dict[str, dict[str, int]] = {}
    try:
        for spec in SPECS:
            if entity is not None and spec.name != entity:
                continue
            summary[spec.name] = _replay_entity(conn, pipeline, spec, handle)
    except BaseException as exc:  # noqa: BLE001
        with db.transaction(conn):
            runlog.finish_run(conn, handle, "failed", error=repr(exc))
        raise

    with db.transaction(conn):
        runlog.finish_run(conn, handle, "succeeded")
    return summary


def _replay_entity(
    conn: sqlite3.Connection, pipeline: str, spec, handle: runlog.RunHandle
) -> dict[str, int]:
    entries = quarantine.open_entries(conn, pipeline, spec.name)
    result = {"candidates": len(entries), "replayed": 0, "still_rejected": 0}
    if not entries:
        return result

    ctx = validate.ValidationContext(conn=conn)
    transformer = TRANSFORMERS[spec.name]
    promotable: list[tuple[int, StagedRecord]] = []
    now = utcnow_iso()

    for entry in entries:
        raw = raw_row_from_payload(
            spec.name, entry.payload, entry.source_file or "quarantine", entry.source_row or 0
        )
        transformed = transformer(raw)
        issues: list[Issue] = list(transformed.issues)
        if not transformed.has_errors:
            issues = validate.merge_issues(
                issues, validate.validate(spec.name, transformed.record, ctx)
            )
        if validate.has_errors(issues):
            with db.transaction(conn):
                quarantine.bump_failure(conn, entry.quarantine_id, issues, now=now)
            result["still_rejected"] += 1
            continue
        promotable.append(
            (entry.quarantine_id, StagedRecord(raw=raw, record=transformed.record, warnings=issues))
        )

    if not promotable:
        return result

    keys = [str(staged.record["_key"]) for _, staged in promotable]
    checksum = batch_checksum((staged.raw.source_row, staged.raw.content_hash) for _, staged in promotable)
    run_id = handle.run_id
    batch_id = "r-" + hashlib.sha256(
        f"{run_id}|{spec.name}|{keys[0]}|{keys[-1]}|{len(keys)}|{checksum}".encode("utf-8")
    ).hexdigest()[:24]
    stats = LoadStats()

    with db.transaction(conn):
        runlog.assert_lease(conn, handle)
        conn.execute(
            LEDGER_INSERT,
            (
                batch_id, pipeline, spec.name, "replay", 0, run_id, keys[0], keys[-1],
                None, None, len(promotable), 0, 0, 0, checksum, now,
            ),
        )
        conn.executemany(
            LANDING_INSERT,
            [
                (
                    batch_id,
                    spec.name,
                    staged.raw.source_file,
                    staged.raw.source_row,
                    staged.raw.natural_key(spec.natural_key),
                    staged.raw.content_hash,
                    json.dumps(dict(staged.raw.payload), sort_keys=True, ensure_ascii=False),
                    now,
                )
                for _, staged in promotable
            ],
        )
        load.load_records(conn, spec.name, [staged for _, staged in promotable], run_id, batch_id, stats, now=now)
        conn.execute(
            "UPDATE etl_batch SET loaded = ?, quarantined = ?, skipped = ? WHERE batch_id = ?",
            (stats.loaded, 0, stats.skipped, batch_id),
        )
        for quarantine_id, _ in promotable:
            quarantine.mark_resolved(conn, quarantine_id, "replayed", run_id, now=now)

    result["replayed"] = len(promotable)
    return result


def discard(conn: sqlite3.Connection, pipeline: str, quarantine_id: int, run_id: str = "operator") -> bool:
    """Retire a record permanently. Extraction will not re-examine its payload."""
    entry = conn.execute(
        "SELECT pipeline FROM etl_quarantine WHERE quarantine_id = ?", (quarantine_id,)
    ).fetchone()
    if entry is None or entry["pipeline"] != pipeline:
        return False
    with db.transaction(conn):
        quarantine.mark_resolved(conn, quarantine_id, "discarded", run_id)
    return True


def export_csv(
    conn: sqlite3.Connection,
    pipeline: str,
    out_path,
    entity: str | None = None,
    status: str = "open",
) -> int:
    entries = quarantine.all_entries(conn, pipeline=pipeline, status=status, limit=100_000)
    rows = [entry for entry in entries if entity is None or entry.entity == entity]
    with open(out_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            ["quarantine_id", "entity", "natural_key", "error_codes", "attempts",
             "source_file", "source_row", "status", "payload_json"]
        )
        for entry in rows:
            writer.writerow(
                [
                    entry.quarantine_id,
                    entry.entity,
                    entry.natural_key,
                    ";".join(entry.error_codes),
                    entry.attempts,
                    entry.source_file,
                    entry.source_row,
                    entry.status,
                    json.dumps(entry.payload, sort_keys=True),
                ]
            )
    return len(rows)

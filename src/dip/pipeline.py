"""Pipeline orchestration.

The unit of atomicity is one **batch**: a bounded slice of the extracted stream. Each
batch is one SQLite transaction covering, in this order:

    landing rows -> curated upserts -> quarantine rows -> batch ledger -> checkpoint
                                                            -> run counters

Everything after the data is metadata *about* that data, so it belongs to the same
commit. Consequences that the test suite verifies:

* Killed before the commit: none of the batch exists. The retry re-derives the same
  batch id, finds no ledger entry and applies it cleanly.
* Killed after the commit: the checkpoint already covers the batch. The retry skips
  it.
* Checkpoint lost or reset: the ledger still knows the batch id, so the batch is
  recognised as already applied and is not written twice.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from . import checkpoint, db, load, quarantine, runlog, schema, validate
from .entities import SPECS, EntitySpec
from .extract import Watermark, batch as batch_rows, extract
from .models import (
    Issue,
    LoadStats,
    RawRow,
    RunResult,
    StagedRecord,
    batch_checksum,
)
from .timeutil import parse_ts, utcnow_iso
from .transform import TRANSFORMERS, dedupe_latest

LEDGER_INSERT = """
INSERT INTO etl_batch (
    batch_id, pipeline, entity, kind, seq, run_id, first_key, last_key, watermark_ts,
    watermark_key, row_count, loaded, quarantined, skipped, checksum, committed_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

LEDGER_FINALIZE = """
UPDATE etl_batch SET loaded = ?, quarantined = ?, skipped = ? WHERE batch_id = ?
"""

LANDING_INSERT = """
INSERT INTO etl_landing (
    batch_id, entity, source_file, source_row, natural_key, content_hash, payload_json,
    ingested_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


@dataclass
class PipelineConfig:
    db_path: str | Path = "warehouse.db"
    source_dir: str | Path = "data/raw"
    pipeline: str = "sales"
    batch_size: int = 100
    lookback_seconds: int = 0
    full: bool = False
    max_batches: int | None = None
    lease_seconds: int = runlog.DEFAULT_LEASE_SECONDS


@dataclass
class Hooks:
    """Observation points. Used by the demo harness to kill a run mid-flight."""

    on_run_start: Callable[[runlog.RunHandle], None] | None = None
    on_entity_start: Callable[[str, int], None] | None = None
    on_batch_start: Callable[[str, int, int], None] | None = None
    on_batch_written: Callable[[str, int, int], None] | None = None
    on_batch_commit: Callable[[str, int, int], None] | None = None


def derive_batch_id(
    pipeline: str, entity: str, first_key: str, last_key: str, count: int, checksum: str
) -> str:
    """Batch identity is a pure function of its content.

    Two runs that see the same rows derive the same id, which is what lets the ledger
    recognise a replayed batch without a coordination service.
    """
    material = f"{pipeline}|{entity}|{first_key}|{last_key}|{count}|{checksum}"
    return "b-" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]


class Pipeline:
    def __init__(
        self,
        config: PipelineConfig,
        conn: sqlite3.Connection | None = None,
        hooks: Hooks | None = None,
    ) -> None:
        self.config = config
        self._owns_conn = conn is None
        self.conn = conn or db.connect(config.db_path)
        self.hooks = hooks or Hooks()

    def close(self) -> None:
        if self._owns_conn:
            self.conn.close()

    def __enter__(self) -> "Pipeline":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # ------------------------------------------------------------------ run
    def run(self) -> RunResult:
        cfg = self.config
        schema.init_db(self.conn)
        mode = "full" if cfg.full else "incremental"

        with db.transaction(self.conn):
            handle = runlog.start_run(self.conn, cfg.pipeline, mode=mode, lease_seconds=cfg.lease_seconds)
        if self.hooks.on_run_start:
            self.hooks.on_run_start(handle)

        result = RunResult(
            run_id=handle.run_id,
            pipeline=cfg.pipeline,
            status="running",
            stats=LoadStats(),
            batches=0,
        )
        try:
            for spec in SPECS:
                self._run_entity(spec, handle, result)
        except BaseException as exc:  # noqa: BLE001 - recorded, then re-raised
            with db.transaction(self.conn):
                runlog.finish_run(self.conn, handle, "failed", error=repr(exc))
            raise

        with db.transaction(self.conn):
            runlog.close_run(self.conn, handle, "succeeded")
        result.status = "succeeded"
        return result

    # --------------------------------------------------------------- entity
    def _run_entity(self, spec: EntitySpec, handle: runlog.RunHandle, result: RunResult) -> None:
        cfg = self.config
        watermark = checkpoint.read(self.conn, cfg.pipeline, spec.name)
        known_bad = quarantine.known_bad_hashes(self.conn, cfg.pipeline, spec.name)
        extracted = extract(
            spec,
            cfg.source_dir,
            watermark=watermark,
            known_bad=known_bad,
            lookback_seconds=cfg.lookback_seconds,
            full=cfg.full,
        )

        if self.hooks.on_entity_start:
            self.hooks.on_entity_start(spec.name, extracted.extracted)

        ctx = validate.ValidationContext(conn=self.conn)
        entity_stats = LoadStats()
        seq = 0
        for rows in batch_rows(extracted.rows, cfg.batch_size, spec):
            if cfg.max_batches is not None and seq >= cfg.max_batches:
                break
            if self.hooks.on_batch_start:
                self.hooks.on_batch_start(spec.name, seq, len(rows))
            entity_stats += self._process_batch(spec, rows, seq, handle, ctx)
            if self.hooks.on_batch_commit:
                self.hooks.on_batch_commit(spec.name, seq, len(rows))
            seq += 1

        result.entities[spec.name] = entity_stats.as_dict()
        result.entities[spec.name]["scanned"] = extracted.scanned
        result.entities[spec.name]["known_bad_skipped"] = extracted.skipped_known_bad
        result.stats += entity_stats
        result.batches += seq

    # ---------------------------------------------------------------- batch
    def _process_batch(
        self,
        spec: EntitySpec,
        rows: list[RawRow],
        seq: int,
        handle: runlog.RunHandle,
        ctx: validate.ValidationContext,
    ) -> LoadStats:
        cfg = self.config
        checksum = batch_checksum((row.source_row, row.content_hash) for row in rows)
        first_key = rows[0].natural_key(spec.natural_key)
        last_key = rows[-1].natural_key(spec.natural_key)
        last_ts = parse_ts(rows[-1].payload.get(spec.watermark_field)) or ""
        watermark = Watermark(ts=last_ts, key=last_key)
        batch_id = derive_batch_id(cfg.pipeline, spec.name, first_key, last_key, len(rows), checksum)
        now = utcnow_iso()
        stats = LoadStats()

        with db.transaction(self.conn):
            # Fence + bounded renewal. Holding the write lock means a takeover cannot
            # slip in between this check and the writes below.
            runlog.assert_lease(self.conn, handle, cfg.lease_seconds)
            applied = self.conn.execute(
                "SELECT 1 FROM etl_batch WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if applied is not None:
                # Same rows, same order, same checksum: this batch already committed.
                # Advance the watermark so the stream keeps moving, write nothing else.
                stats.applied_already = len(rows)
                checkpoint.advance(self.conn, cfg.pipeline, spec.name, watermark, handle.run_id, 0)
                runlog.record_batch_progress(self.conn, handle, len(rows), 0, 0, len(rows))
                return stats

            # The ledger row goes in first so the landing zone's foreign key holds from
            # the first insert; its counters are finalised at the end of this transaction.
            self._insert_ledger(
                batch_id, spec, seq, handle.run_id, first_key, last_key, watermark, len(rows),
                stats, checksum, now,
            )
            self._land(rows, batch_id, spec, now)
            staged, rejected = self._stage(spec, rows, ctx, stats)
            load.load_records(self.conn, spec.name, staged, handle.run_id, batch_id, stats, now=now)

            for raw, issues in rejected:
                quarantine.record(
                    self.conn, cfg.pipeline, raw, issues, batch_id, handle.run_id, now=now
                )
                stats.quarantined += 1

            if self.hooks.on_batch_written:
                self.hooks.on_batch_written(spec.name, seq, len(rows))
            self.conn.execute(
                LEDGER_FINALIZE, (stats.loaded, stats.quarantined, stats.skipped, batch_id)
            )
            checkpoint.advance(
                self.conn, cfg.pipeline, spec.name, watermark, handle.run_id, stats.loaded
            )
            runlog.record_batch_progress(
                self.conn, handle, len(rows), stats.loaded, stats.quarantined, stats.skipped
            )
        return stats

    def _insert_ledger(
        self,
        batch_id: str,
        spec: EntitySpec,
        seq: int,
        run_id: str,
        first_key: str,
        last_key: str,
        watermark: Watermark,
        row_count: int,
        stats: LoadStats,
        checksum: str,
        now: str,
        kind: str = "stream",
    ) -> None:
        self.conn.execute(
            LEDGER_INSERT,
            (
                batch_id,
                self.config.pipeline,
                spec.name,
                kind,
                seq,
                run_id,
                first_key,
                last_key,
                watermark.ts,
                watermark.key,
                row_count,
                stats.loaded,
                stats.quarantined,
                stats.skipped,
                checksum,
                now,
            ),
        )

    def _land(self, rows: list[RawRow], batch_id: str, spec: EntitySpec, now: str) -> None:
        self.conn.executemany(
            LANDING_INSERT,
            [
                (
                    batch_id,
                    spec.name,
                    row.source_file,
                    row.source_row,
                    row.natural_key(spec.natural_key),
                    row.content_hash,
                    json.dumps(dict(row.payload), sort_keys=True, ensure_ascii=False),
                    now,
                )
                for row in rows
            ],
        )

    def _stage(
        self,
        spec: EntitySpec,
        rows: list[RawRow],
        ctx: validate.ValidationContext,
        stats: LoadStats,
    ) -> tuple[list[StagedRecord], list[tuple[RawRow, list[Issue]]]]:
        winners, dropped = dedupe_latest(rows, spec.natural_key, spec.watermark_field)
        stats.duplicate += dropped

        transformer = TRANSFORMERS[spec.name]
        staged: list[StagedRecord] = []
        rejected: list[tuple[RawRow, list[Issue]]] = []

        for raw in winners:
            transformed = transformer(raw)
            issues = transformed.issues
            # Business rules need canonical values, so they only run when the row
            # transformed cleanly. A row rejected here is rejected once, not twice.
            if not transformed.has_errors:
                issues = validate.merge_issues(
                    issues, validate.validate(spec.name, transformed.record, ctx)
                )
            if validate.has_errors(issues):
                rejected.append((raw, issues))
                continue
            staged.append(StagedRecord(raw=raw, record=transformed.record, warnings=issues))

        if spec.name == "customers":
            for item in staged:
                ctx.remember(item.record["customer_id"])
        return staged, rejected


def raw_row_from_payload(
    entity: str, payload: dict[str, str], source_file: str = "quarantine", source_row: int = 0
) -> RawRow:
    return RawRow(entity=entity, source_file=source_file, source_row=source_row, payload=payload)

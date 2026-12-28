"""Reconciliation: compare the source feed with the warehouse.

:mod:`dip.verify` answers "is the warehouse consistent with itself". It cannot answer
"does the warehouse agree with the source", because it never reads the source. That is
this module's job, and it is the check a release sign-off actually needs.

The comparison is source-derived. For every key the pipeline landed, the transform
rules are re-applied to the *landed payload* and the result is compared with the
curated row, column by column. A loader that wrote the wrong value, dropped a row or
left a rejected row out of the quarantine therefore fails here even though the ledger,
the landing zone and the curated tables still agree with each other.

Independence is deliberate: this module uses the source reader (``extract.read_source``)
and the rule layer (``transform``, ``validate``), never ``pipeline`` or ``load``. The
hash the loader records and :func:`projection_hash` here are two implementations of one
definition; ``tests/test_reconcile.py`` pins them together.

Reading the feed is a full scan, and reconciliation is a point-in-time report: run it
against a quiet pipeline. A live lease is reported so a partial view cannot be mistaken
for a finished load.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from . import transform, validate
from .entities import SPECS, EntitySpec
from .extract import read_source
from .models import RawRow, content_hash
from .timeutil import parse_ts, utcnow_iso
from .verify import INFORMATIONAL, Check, failures

# Every statement is a literal per entity, following the convention in verify.py: no
# SQL text is ever assembled from a value, so a payload cannot reach the query.
CURATED_SQL = {
    "customers": "SELECT * FROM customers ORDER BY customer_id",
    "orders": "SELECT * FROM orders ORDER BY order_id",
}

LANDING_SQL = {
    "customers": (
        "SELECT landing_id, batch_id, natural_key, source_row, payload_json "
        "FROM etl_landing WHERE entity = 'customers' ORDER BY landing_id"
    ),
    "orders": (
        "SELECT landing_id, batch_id, natural_key, source_row, payload_json "
        "FROM etl_landing WHERE entity = 'orders' ORDER BY landing_id"
    ),
}

QUARANTINE_VERSIONS_SQL = {
    "customers": (
        "SELECT DISTINCT natural_key, content_hash FROM etl_quarantine WHERE entity = 'customers'"
    ),
    "orders": (
        "SELECT DISTINCT natural_key, content_hash FROM etl_quarantine WHERE entity = 'orders'"
    ),
}

LEDGER_SQL = {
    "customers": (
        "SELECT batch_id, row_count, loaded, quarantined, skipped FROM etl_batch "
        "WHERE entity = 'customers' AND (? IS NULL OR pipeline = ?)"
    ),
    "orders": (
        "SELECT batch_id, row_count, loaded, quarantined, skipped FROM etl_batch "
        "WHERE entity = 'orders' AND (? IS NULL OR pipeline = ?)"
    ),
}

CHECKPOINT_SQL = {
    "customers": (
        "SELECT watermark_ts, watermark_key FROM etl_checkpoint "
        "WHERE entity = 'customers' AND (? IS NULL OR pipeline = ?)"
    ),
    "orders": (
        "SELECT watermark_ts, watermark_key FROM etl_checkpoint "
        "WHERE entity = 'orders' AND (? IS NULL OR pipeline = ?)"
    ),
}

LEASE_SQL = "SELECT run_id, lease_expires_at FROM etl_lock WHERE pipeline = ?"

SAMPLE_LIMIT = 3


@dataclass
class _Version:
    """One landed version of a source key."""

    landing_id: int
    batch_id: str
    payload: dict[str, str]
    source_row: int
    ts: str

    @property
    def rank(self) -> tuple[str, int]:
        return (self.ts, self.source_row)


@dataclass
class _EntityFacts:
    source_rows: int = 0
    source_keys: int = 0
    landing_rows: int = 0
    landing_keys: int = 0
    curated_rows: int = 0
    quarantined_keys: int = 0
    ledger_rows: int = 0
    batches: int = 0
    backlog_rows: int = 0
    largest_position: str = ""
    checkpoint: str = ""

    def as_dict(self) -> dict[str, object]:
        return {
            "source_rows": self.source_rows,
            "source_keys": self.source_keys,
            "landing_rows": self.landing_rows,
            "landing_keys": self.landing_keys,
            "curated_rows": self.curated_rows,
            "quarantined_keys": self.quarantined_keys,
            "ledger_rows": self.ledger_rows,
            "batches": self.batches,
            "backlog_rows": self.backlog_rows,
            "largest_source_position": self.largest_position,
            "checkpoint_position": self.checkpoint,
        }


@dataclass
class _EntityReport:
    facts: _EntityFacts = field(default_factory=_EntityFacts)
    checks: list[Check] = field(default_factory=list)


def projection_hash(record: dict) -> str:
    """Hash of a transformed record, as the loader records it.

    ``_``-prefixed members are pipeline bookkeeping (``_key``) and are not part of the
    stored row, so they are excluded here exactly as ``load.record_hash`` excludes them.
    """
    return content_hash({key: value for key, value in record.items() if not key.startswith("_")})


def assess(spec: EntitySpec, payload: dict[str, str], ctx: validate.ValidationContext):
    """Apply the published rules to a payload and return ``(record, issues)``.

    This mirrors the decision the pipeline makes for a single row: transform first, and
    run the business rules only when the transform is clean, because the rules need
    canonical values. The rules themselves are shared, not reimplemented.
    """
    row = RawRow(entity=spec.name, source_file="landing", source_row=0, payload=payload)
    transformed = transform.TRANSFORMERS[spec.name](row)
    issues = transformed.issues
    if not transformed.has_errors:
        issues = validate.merge_issues(
            issues, validate.validate(spec.name, transformed.record, ctx)
        )
    return transformed.record, issues


def position(spec: EntitySpec, payload: dict[str, str]) -> str:
    return parse_ts(payload.get(spec.watermark_field)) or ""


def _stored_position(value: object) -> str:
    """Normalise a stored watermark for comparison.

    A checkpoint written before timestamps kept fractional seconds holds the legacy
    shorter form, which does not sort against the current one even though it denotes the
    same instant.
    """
    text = "" if value is None else str(value)
    return parse_ts(text) or text


def reconcile(
    conn: sqlite3.Connection,
    source_dir: str | Path,
    pipeline: str | None = None,
    specs: Iterable[EntitySpec] = SPECS,
) -> dict[str, object]:
    """Compare every source key with the warehouse and return a JSON-ready report."""
    root = Path(source_dir)
    entities: dict[str, dict[str, object]] = {}
    checks: list[Check] = []

    for spec in specs:
        report = _reconcile_entity(conn, root, spec, pipeline)
        entities[spec.name] = report.facts.as_dict()
        checks.extend(report.checks)

    checks.append(_pipeline_idle(conn, pipeline))
    failed = failures(checks)
    return {
        "ok": not failed,
        "pipeline": pipeline,
        "source_dir": str(root),
        "generated_at": utcnow_iso(),
        "entities": entities,
        "checks": [check.as_dict() for check in checks],
        "failures": [check.name for check in failed],
    }


def _reconcile_entity(
    conn: sqlite3.Connection, source_dir: Path, spec: EntitySpec, pipeline: str | None
) -> _EntityReport:
    facts = _EntityFacts()
    checks: list[Check] = []

    source_rows = read_source(source_dir / spec.source_file, spec)
    source_keys = {row.natural_key(spec.natural_key) for row in source_rows}
    # The newest version of each key in the feed is what the warehouse must hold. Picking
    # it here (rather than trusting the newest *landed* version) is what catches an update
    # the watermark skipped: the landing zone would only ever show what was processed.
    source_newest: dict[str, tuple[tuple[str, int], RawRow]] = {}
    for row in source_rows:
        key = row.natural_key(spec.natural_key)
        rank = (position(spec, dict(row.payload)), row.source_row)
        current = source_newest.get(key)
        if current is None or rank > current[0]:
            source_newest[key] = (rank, row)
    # A feed may repeat a key out of order, so the last occurrence is not necessarily the
    # newest. Describe each key by its newest position: the largest position, the backlog
    # and the checkpoint comparison must agree with the projection above.
    source_positions = {key: rank[0] for key, (rank, _) in source_newest.items()}
    largest_position = max(
        ((value, key) for key, value in source_positions.items()), default=("", "")
    )

    curated = {row[spec.natural_key]: dict(row) for row in conn.execute(CURATED_SQL[spec.name])}
    quarantined_rows = list(conn.execute(QUARANTINE_VERSIONS_SQL[spec.name]))
    quarantined = {row["natural_key"] for row in quarantined_rows if row["natural_key"]}
    quarantined_versions = {
        (row["natural_key"], row["content_hash"])
        for row in quarantined_rows
        if row["natural_key"] and row["content_hash"]
    }
    ledger = list(conn.execute(LEDGER_SQL[spec.name], (pipeline, pipeline)))
    checkpoint_row = conn.execute(CHECKPOINT_SQL[spec.name], (pipeline, pipeline)).fetchone()
    stored_checkpoint = (
        (checkpoint_row["watermark_ts"] or "", checkpoint_row["watermark_key"] or "")
        if checkpoint_row is not None
        else ("", "")
    )
    checkpoint = (_stored_position(stored_checkpoint[0]), stored_checkpoint[1])

    versions: dict[str, list[_Version]] = {}
    landing_rows = 0
    for row in conn.execute(LANDING_SQL[spec.name]):
        landing_rows += 1
        payload = json.loads(row["payload_json"])
        versions.setdefault(row["natural_key"], []).append(
            _Version(
                landing_id=row["landing_id"],
                batch_id=row["batch_id"],
                payload=payload,
                source_row=row["source_row"],
                ts=position(spec, payload),
            )
        )

    facts.source_rows = len(source_rows)
    facts.source_keys = len(source_keys)
    facts.landing_rows = landing_rows
    facts.landing_keys = len(versions)
    facts.curated_rows = len(curated)
    facts.quarantined_keys = len(quarantined)
    facts.ledger_rows = sum(row["row_count"] for row in ledger)
    facts.batches = len(ledger)
    facts.largest_position = f"{largest_position[0]}@{largest_position[1]}"
    facts.checkpoint = (
        f"{stored_checkpoint[0]}@{stored_checkpoint[1]}" if stored_checkpoint[0] else ""
    )

    unaccounted = sorted(source_keys - set(curated) - quarantined)
    backlog = [
        key
        for key in unaccounted
        if not checkpoint[0] or (source_positions.get(key, ""), key) > checkpoint
    ]
    facts.backlog_rows = len(backlog)

    checks.append(
        _check(
            spec,
            "source_keys_accounted",
            not unaccounted,
            f"{len(source_keys)} source keys: {len(source_keys) - len(unaccounted)} loaded or "
            f"quarantined, {len(unaccounted)} unaccounted"
            + _sample(unaccounted)
            + (
                ""
                if not unaccounted
                else f" ({len(backlog)} of them are still ahead of the checkpoint)"
            ),
        )
    )

    phantom = sorted(set(curated) - source_keys)
    checks.append(
        _check(
            spec,
            "no_phantom_keys",
            not phantom,
            f"{len(phantom)} curated keys are absent from the feed" + _sample(phantom),
        )
    )

    landed_outside = sorted(set(versions) - source_keys)
    checks.append(
        _check(
            spec,
            "landed_keys_within_feed",
            not landed_outside,
            f"{len(landed_outside)} landed keys are absent from the feed"
            + _sample(landed_outside),
        )
    )

    checks.append(
        _check(
            spec,
            "ledger_matches_landing",
            facts.ledger_rows == landing_rows,
            f"ledger row_count {facts.ledger_rows} vs landing rows {landing_rows}",
        )
    )

    unbalanced = [
        row["batch_id"]
        for row in ledger
        if row["row_count"] != row["loaded"] + row["quarantined"] + row["skipped"]
    ]
    checks.append(
        _check(
            spec,
            "ledger_balanced",
            not unbalanced,
            f"{len(ledger)} batches, "
            + ("every row counted once" if not unbalanced else f"{len(unbalanced)} unbalanced")
            + _sample(unbalanced),
        )
    )

    checks.append(
        _check(
            spec,
            "checkpoint_within_feed",
            checkpoint == ("", "") or checkpoint <= largest_position,
            f"checkpoint {facts.checkpoint or 'empty'} vs largest source position "
            f"{facts.largest_position or 'none'}",
        )
    )

    # A watermark that is ahead of the data is the one direction the pipeline cannot
    # produce on its own: it means the checkpoint was advanced over rows that never
    # committed, so those rows would never be read again.
    unprocessed_before_watermark = sorted(
        key
        for key, key_position in source_positions.items()
        if checkpoint[0] and (key_position, key) <= checkpoint
        and key not in versions
        and key not in quarantined
    )
    checks.append(
        _check(
            spec,
            "checkpoint_covers_landed",
            not unprocessed_before_watermark,
            f"{len(unprocessed_before_watermark)} keys sit at or below the checkpoint "
            "without a landing record" + _sample(unprocessed_before_watermark),
        )
    )

    projection_mismatches = _projection_mismatches(
        spec, source_newest, curated, quarantined_versions, conn
    )
    checks.append(
        _check(
            spec,
            "projection_matches_warehouse",
            not projection_mismatches,
            f"{len(source_newest)} source keys re-derived from their newest feed version, "
            f"{len(projection_mismatches)} disagree with the warehouse"
            + _sample(projection_mismatches),
        )
    )

    checks.append(
        Check(
            f"backlog_{spec.name}",
            True,
            f"{facts.backlog_rows} source keys ahead of the checkpoint "
            f"(informational: run the pipeline to close the gap)",
            kind=INFORMATIONAL,
        )
    )
    return _EntityReport(facts=facts, checks=checks)


def _projection_mismatches(
    spec: EntitySpec,
    source_newest: dict[str, tuple[tuple[str, int], RawRow]],
    curated: dict[str, dict],
    quarantined_versions: set[tuple[str, str]],
    conn: sqlite3.Connection,
) -> list[str]:
    """Re-derive each source key from its newest feed version and diff it.

    The feed, not the landing zone, is the authority here. A version the watermark
    skipped never reached the landing zone, so comparing only landed payloads would let
    the warehouse keep an old value while this report said the two agreed.
    """
    ctx = validate.ValidationContext(conn=conn)
    mismatches: list[str] = []
    for key, (_, raw) in sorted(source_newest.items()):
        record, issues = assess(spec, dict(raw.payload), ctx)
        row = curated.get(key)
        if validate.has_errors(issues):
            # Nothing at the newest position is loadable: that rejected version must be
            # held in the quarantine even when an older curated version is still present.
            if (key, raw.content_hash) not in quarantined_versions:
                mismatches.append(f"{key}: rejected by the rules but absent from the quarantine")
            continue
        if row is None:
            mismatches.append(f"{key}: missing from the warehouse")
        elif not _matches(row, record):
            mismatches.append(f"{key}: " + _difference(row, record))
    return mismatches


def _matches(row: dict, record: dict) -> bool:
    if row.get("content_hash") != projection_hash(record):
        return False
    return all(
        row.get(column) == value
        for column, value in record.items()
        if not column.startswith("_") and column in row
    )


def _difference(row: dict, record: dict) -> str:
    for column, value in record.items():
        if column.startswith("_") or column not in row:
            continue
        if row[column] != value:
            return f"{column} {row[column]!r} != expected {value!r}"
    return f"content_hash {row.get('content_hash')!r} != expected {projection_hash(record)!r}"


def _check(spec: EntitySpec, name: str, ok: bool, detail: str) -> Check:
    return Check(f"{name}_{spec.name}", ok, f"{spec.name}: {detail}")


def _sample(values: list[str]) -> str:
    if not values:
        return ""
    shown = ", ".join(str(value) for value in values[:SAMPLE_LIMIT])
    suffix = "" if len(values) <= SAMPLE_LIMIT else f", +{len(values) - SAMPLE_LIMIT} more"
    return f" (e.g. {shown}{suffix})"


def _pipeline_idle(conn: sqlite3.Connection, pipeline: str | None) -> Check:
    if pipeline is None:
        return Check(
            "pipeline_idle", True, "no pipeline filter: every pipeline included", kind=INFORMATIONAL
        )
    row = conn.execute(LEASE_SQL, (pipeline,)).fetchone()
    if row is None:
        return Check("pipeline_idle", True, f"pipeline {pipeline!r} holds no lease", kind=INFORMATIONAL)
    return Check(
        "pipeline_idle",
        True,
        f"pipeline {pipeline!r} is leased by run {row['run_id']} until "
        f"{row['lease_expires_at']}: this report is a point-in-time view",
        kind=INFORMATIONAL,
    )

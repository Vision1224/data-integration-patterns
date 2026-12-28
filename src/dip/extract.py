"""Extraction: read a source feed, discard what is already processed, emit batches.

Incremental extraction uses a **keyset watermark** - ``(updated_at, natural_key)``
compared as a tuple - rather than ``updated_at > watermark``. Two records sharing a
timestamp is normal (a bulk update in the source system), and a strict ``>`` would
either skip one of them or, with ``>=``, reprocess the whole tie group forever. The
natural key in the watermark makes the boundary exact and the progress resumable.

Records whose watermark field cannot be parsed cannot be positioned in the stream, so
they are always candidates. Re-extracting them is harmless because the quarantine
keeps one row per distinct bad payload and the extraction filter below skips payloads
already known to be bad.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator, Sequence

from .entities import EntitySpec
from .models import RawRow
from .timeutil import parse_ts, shift_ts


@dataclass(frozen=True)
class Watermark:
    ts: str = ""
    key: str = ""

    def __post_init__(self) -> None:
        # A checkpoint written before timestamps kept fractional seconds holds the legacy
        # second-precision form. Normalise it on the way in so an upgraded reader compares
        # it like any other position instead of hiding the rest of that second.
        if self.ts:
            normalised = parse_ts(self.ts)
            if normalised is not None and normalised != self.ts:
                object.__setattr__(self, "ts", normalised)

    @property
    def is_empty(self) -> bool:
        return self.ts == "" and self.key == ""

    def as_tuple(self) -> tuple[str, str]:
        return (self.ts, self.key)


@dataclass
class ExtractResult:
    rows: list[RawRow]
    scanned: int = 0
    skipped_known_bad: int = 0
    skipped_below_watermark: int = 0

    @property
    def extracted(self) -> int:
        return len(self.rows)


def _embedded_line_breaks(payload: dict) -> int:
    """Count the physical line breaks inside one parsed CSV record.

    ``csv`` reports the line on which a record *ends*. A quoted field may contain
    newlines, so the line where the record *starts* is the end line minus those breaks.
    Blank lines between records are skipped by the reader and are not part of the
    record, which is why they must not be counted here either. The reader treats a lone
    carriage return as a line break too, so ``\\r\\n`` counts once and a bare ``\\r``
    counts once.
    """
    text = "".join(str(value) for value in payload.values() if value is not None)
    return text.count("\n") + text.count("\r") - text.count("\r\n")


def read_source(path: Path, spec: EntitySpec) -> list[RawRow]:
    """Read a CSV feed into :class:`RawRow` objects with 1-based physical line numbers.

    ``source_row`` is the line where the record starts, not its ordinal position. The
    distinction matters as soon as a quoted field contains a newline: an ordinal counter
    drifts one line per embedded break and every later record points at the wrong place
    in the file.
    """
    rows: list[RawRow] = []
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            return rows
        missing = [column for column in spec.required_columns if column not in reader.fieldnames]
        if missing:
            raise ValueError(f"{path.name}: missing required columns {missing}")
        for payload in reader:
            start_line = reader.line_num - _embedded_line_breaks(payload)
            rows.append(
                RawRow(
                    entity=spec.name,
                    source_file=path.name,
                    source_row=start_line,
                    payload={column: (payload.get(column) or "") for column in spec.columns},
                )
            )
    return rows


def extract(
    spec: EntitySpec,
    source_dir: Path | str,
    watermark: Watermark | None = None,
    known_bad: Iterable[str] = (),
    lookback_seconds: int = 0,
    full: bool = False,
) -> ExtractResult:
    """Select the rows that this run must process, ordered by watermark position."""
    path = Path(source_dir) / spec.source_file
    if not path.exists():
        raise FileNotFoundError(f"source file not found: {path}")

    watermark = watermark or Watermark()
    known_bad_hashes = set(known_bad)
    lookback_floor = (
        shift_ts(watermark.ts, -lookback_seconds)
        if (lookback_seconds > 0 and watermark.ts)
        else None
    )

    result = ExtractResult(rows=[])
    candidates: list[tuple[tuple[str, str], RawRow]] = []

    for row in read_source(path, spec):
        result.scanned += 1
        ts = parse_ts(row.payload.get(spec.watermark_field))
        key = row.natural_key(spec.natural_key)
        position = (ts or "", key)

        if not full and ts is not None and not watermark.is_empty:
            if position <= watermark.as_tuple() and not (
                lookback_floor is not None and ts >= lookback_floor
            ):
                result.skipped_below_watermark += 1
                continue

        if row.content_hash in known_bad_hashes:
            result.skipped_known_bad += 1
            continue

        candidates.append((position, row))

    candidates.sort(key=lambda item: (item[0], item[1].source_row))
    result.rows = [row for _, row in candidates]
    return result


def batch(rows: Sequence[RawRow], size: int) -> Iterator[list[RawRow]]:
    if size <= 0:
        raise ValueError("batch size must be positive")
    for start in range(0, len(rows), size):
        yield list(rows[start : start + size])

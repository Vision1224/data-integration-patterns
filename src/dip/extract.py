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


_BLANK_LINES = frozenset({"\n", "\r\n", "\r", ""})


class _LineTracker:
    """Iterate physical lines and remember where the current record started.

    ``csv`` reports the line a record *ends* on, and counting newlines in the parsed
    values is not reliable: an unterminated quoted field absorbs the file's final
    newline, and ``DictReader`` hides extra fields in a list, so their newlines would be
    missed. Watching the lines the reader actually pulls is exact in both cases, and it
    also steps over blank lines the reader skips between records.
    """

    def __init__(self, handle) -> None:
        self._lines = iter(handle)
        self.line_number = 0
        self.start: int | None = None
        self.exhausted = False
        self.record: list[str] = []

    def __iter__(self):
        return self

    def __next__(self) -> str:
        try:
            line = next(self._lines)
        except StopIteration:
            self.exhausted = True
            raise
        self.line_number += 1
        if self.start is None and line not in _BLANK_LINES:
            self.start = self.line_number
        if self.start is not None:
            self.record.append(line)
        return line


def _check_header(path: Path) -> None:
    """Parse the header strictly: an unclosed quote there swallows the data rows.

    Data rows stay lenient so that a bad record is quarantined rather than fatal.
    """
    with path.open(newline="", encoding="utf-8-sig") as handle:
        try:
            next(csv.reader(handle, strict=True), None)
        except csv.Error as exc:
            raise ValueError(f"{path.name}: bad header, check for an unclosed quote ({exc})") from exc


def _check_quoting(path: Path, start_line: int, tracker: _LineTracker) -> None:
    """Re-parse strictly a record that ran over several lines or into the end of the file.

    A valid multi-line value passes. A stray quote does not, whether it ran to the end or
    was "closed" by the opening quote of a later value. Any later quote
    directly followed by a comma or line break also closes it, and the result is valid
    CSV, which no parser can tell from a real value.
    """
    if len(tracker.record) < 2 and not tracker.exhausted:
        return
    try:
        list(csv.reader(tracker.record, strict=True))
    except csv.Error as exc:
        raise ValueError(f"{path.name}: line {start_line}: unclosed quote ({exc})") from exc


def read_source(path: Path, spec: EntitySpec) -> list[RawRow]:
    """Read a CSV feed into :class:`RawRow` objects with 1-based physical line numbers.

    ``source_row`` is the line where the record starts, not its ordinal position. The
    distinction matters as soon as a quoted field contains a newline: an ordinal counter
    drifts one line per embedded break and every later record points at the wrong place
    in the file.
    """
    rows: list[RawRow] = []
    _check_header(path)
    with path.open(newline="", encoding="utf-8-sig") as handle:
        tracker = _LineTracker(handle)
        reader = csv.DictReader(tracker)
        if reader.fieldnames is None:
            # A header-only feed is a quiet period; no header at all is a broken export.
            raise ValueError(f"{path.name}: file is empty, no header row")
        missing = [column for column in spec.required_columns if column not in reader.fieldnames]
        if missing:
            raise ValueError(f"{path.name}: missing required columns {missing}")
        tracker.start = None
        tracker.record.clear()
        for payload in reader:
            start_line = tracker.start if tracker.start is not None else reader.line_num
            tracker.start = None
            # A stray quote swallows later rows. A short record is left for quarantine to
            # report; one that still looks complete would lose those rows unnoticed.
            if all(payload[c] is not None for c in spec.required_columns):
                _check_quoting(path, start_line, tracker)
            tracker.record.clear()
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


def _position(row: RawRow, spec: EntitySpec) -> tuple[str, str]:
    ts = parse_ts(row.payload.get(spec.watermark_field))
    key = row.natural_key(spec.natural_key)
    return (ts or "", key)


def batch(
    rows: Sequence[RawRow], size: int, spec: EntitySpec | None = None
) -> Iterator[list[RawRow]]:
    """Yield slices of ``rows``, never splitting a watermark tie group.

    When ``spec`` is supplied, adjacent rows with the same ``(updated_at, natural_key)``
    stay in one batch so committing it cannot advance the checkpoint past an uncommitted
    version sharing that exact watermark position.
    """
    if size <= 0:
        raise ValueError("batch size must be positive")
    if spec is None:
        for start in range(0, len(rows), size):
            yield list(rows[start : start + size])
        return

    index = 0
    total = len(rows)
    while index < total:
        end = min(index + size, total)
        boundary = _position(rows[end - 1], spec)
        while end < total and _position(rows[end], spec) == boundary:
            end += 1
        yield list(rows[index:end])
        index = end

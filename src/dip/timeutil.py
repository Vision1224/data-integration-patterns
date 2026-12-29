"""Timestamp handling: one canonical on-disk representation, many accepted inputs.

Every timestamp that leaves this module is an ISO-8601 UTC string ending in ``Z``,
always with exactly six fractional digits (``YYYY-MM-DDTHH:MM:SS.ffffffZ``). A single
fixed-width form is what makes the watermark comparison in :mod:`dip.extract` a plain
string comparison, and what makes stored values comparable across sources that disagree
about date formats.

The fraction is always present, including ``.000000``, because a variable-width form
would break that ordering: ``...00Z`` sorts after ``...00.200000Z`` (``Z`` > ``.``),
so a second-precision watermark would hide every sub-second update in the same second.
Dropping the fraction is what allowed a lost update in the first place.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone

CANONICAL_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"

# Accepted non-ISO shapes. Tried in order; first match wins.
_FALLBACK_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y %H:%M",
    "%m/%d/%Y",
    "%d-%b-%Y",
    "%d-%b-%Y %H:%M:%S",
)

# Python 3.14 reads "24:00" as the next day's midnight; older versions reject it.
_HOUR_24 = re.compile(r"\d{4}(?:-?\d\d-?\d\d|-?W\d\d(?:-?\d)?)\D24")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utcnow_iso() -> str:
    return format_ts(utcnow())


def format_ts(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    year = f"{value.year:04d}"
    return year + value.strftime(CANONICAL_FORMAT[2:])


def parse_ts(raw: object) -> str | None:
    """Return a canonical UTC timestamp, or ``None`` when *raw* cannot be parsed.

    ``None`` (rather than an exception) is deliberate: an unparseable timestamp is a
    data-quality outcome that must be quarantined, not a crash.
    """
    if raw is None:
        return None
    if isinstance(raw, datetime):
        try:
            return format_ts(raw)
        except OverflowError:
            return None
    text = str(raw).strip()
    if not text:
        return None
    parsed = to_datetime(text)
    return None if parsed is None else format_ts(parsed)


def to_datetime(text: str) -> datetime | None:
    """Parse any accepted timestamp shape into an aware UTC datetime.

    Accepts the legacy second-precision canonical form (``...:SSZ``) as well as the
    current fixed-width form, so values written before the precision upgrade stay
    readable without a rewrite.
    """
    if _HOUR_24.match(text):
        return None
    candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    try:
        value = datetime.fromisoformat(candidate)
    except ValueError:
        for fmt in _FALLBACK_FORMATS:
            try:
                value = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    try:
        return value.astimezone(timezone.utc)
    except OverflowError:  # the offset pushes the instant outside year 1..9999
        return None


def shift_ts(canonical: str, seconds: int) -> str:
    """Shift a canonical timestamp by *seconds* (used for lookback windows)."""
    base = to_datetime(canonical)
    if base is None:
        raise ValueError(f"not a canonical timestamp: {canonical!r}")
    return format_ts(base + timedelta(seconds=seconds))

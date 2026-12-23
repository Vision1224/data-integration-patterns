"""Timestamp handling: one canonical on-disk representation, many accepted inputs.

Every timestamp that leaves this module is an ISO-8601 UTC string ending in ``Z``
(``YYYY-MM-DDTHH:MM:SSZ``). A single canonical form is what makes the watermark
comparison in :mod:`dip.extract` a plain string comparison, and what makes stored
values comparable across sources that disagree about date formats.
"""

from __future__ import annotations

from datetime import datetime, timezone

CANONICAL_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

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


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utcnow_iso() -> str:
    return format_ts(utcnow())


def format_ts(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime(CANONICAL_FORMAT)


def parse_ts(raw: object) -> str | None:
    """Return a canonical UTC timestamp, or ``None`` when *raw* cannot be parsed.

    ``None`` (rather than an exception) is deliberate: an unparseable timestamp is a
    data-quality outcome that must be quarantined, not a crash.
    """
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return format_ts(raw)
    text = str(raw).strip()
    if not text:
        return None

    candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    try:
        return format_ts(datetime.fromisoformat(candidate))
    except ValueError:
        pass

    for fmt in _FALLBACK_FORMATS:
        try:
            return format_ts(datetime.strptime(text, fmt))
        except ValueError:
            continue
    return None


def shift_ts(canonical: str, seconds: int) -> str:
    """Shift a canonical timestamp by *seconds* (used for lookback windows)."""
    base = datetime.strptime(canonical, CANONICAL_FORMAT).replace(tzinfo=timezone.utc)
    return format_ts(base.fromtimestamp(base.timestamp() + seconds))

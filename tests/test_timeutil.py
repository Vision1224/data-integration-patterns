"""Timestamp canonicalisation."""

from __future__ import annotations

import pytest

from dip.timeutil import format_ts, parse_ts, shift_ts


@pytest.mark.parametrize(
    "raw",
    [
        "2026-01-05T09:00:00Z",
        "2026-01-05T09:00:00+00:00",
        "2026-01-05T09:00:00",
        "2026-01-05 09:00:00",
        "2026-01-05 09:00",
        "2026/01/05 09:00:00",
        "01/05/2026 09:00",
    ],
)
def test_equivalent_representations_share_one_canonical_form(raw: str) -> None:
    assert parse_ts(raw) == "2026-01-05T09:00:00.000000Z"


def test_date_only_values_are_midnight_utc() -> None:
    assert parse_ts("2026-01-05") == "2026-01-05T00:00:00.000000Z"


def test_offsets_are_converted_to_utc() -> None:
    assert parse_ts("2026-01-05T11:00:00+02:00") == "2026-01-05T09:00:00.000000Z"


@pytest.mark.parametrize("raw", ["", "   ", None, "not-a-date", "2026-13-40", "05/01/2026 99:99"])
def test_unparseable_values_return_none(raw: object) -> None:
    assert parse_ts(raw) is None


def test_canonical_strings_sort_chronologically() -> None:
    stamps = [parse_ts(value) for value in ("2026-01-05 09:00", "2026-01-05 10:00", "2025-12-31")]
    assert sorted(stamps) == [
        "2025-12-31T00:00:00.000000Z",
        "2026-01-05T09:00:00.000000Z",
        "2026-01-05T10:00:00.000000Z",
    ]


def test_shift_ts_moves_backwards() -> None:
    assert shift_ts("2026-01-10T00:00:00Z", -86_400) == "2026-01-09T00:00:00.000000Z"


def test_format_ts_normalises_naive_datetimes_as_utc() -> None:
    from datetime import datetime

    assert format_ts(datetime(2026, 1, 5, 9, 0)) == "2026-01-05T09:00:00.000000Z"

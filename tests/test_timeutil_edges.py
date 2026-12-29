"""Edge cases for timestamp canonicalisation and the entity registry.

These complement ``tests/test_timeutil.py``: offsets at the edges of a day, naive
values, calendar boundaries and malformed input. Two behaviours the module
documents are known to be broken; they are pinned as strict xfails so a fix turns
them into a failure that asks for the mark to be removed.
"""

from __future__ import annotations

import re
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import pytest

from dip.entities import BY_NAME, CUSTOMERS, ORDERS, SPECS, EntitySpec
from dip.timeutil import format_ts, parse_ts, shift_ts, to_datetime, utcnow_iso

UTC = timezone.utc


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-01-05T00:30:00+05:30", "2026-01-04T19:00:00.000000Z"),
        ("2026-01-05T23:30:00-05:00", "2026-01-06T04:30:00.000000Z"),
        ("2026-01-05T09:00:00+14:00", "2026-01-04T19:00:00.000000Z"),
        ("2026-01-05T09:00:00-12:00", "2026-01-05T21:00:00.000000Z"),
        ("2026-01-05T09:00:00+0200", "2026-01-05T07:00:00.000000Z"),
    ],
)
def test_offsets_convert_to_utc_across_the_date_boundary(raw: str, expected: str) -> None:
    assert parse_ts(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "2026-01-05T09:00:00Z",
        "2026-01-05T09:00:00z",
        "2026-01-05T09:00:00+00:00",
        "2026-01-05T09:00:00-00:00",
    ],
)
def test_every_utc_spelling_shares_one_canonical_form(raw: str) -> None:
    assert parse_ts(raw) == "2026-01-05T09:00:00.000000Z"


def test_naive_iso_value_is_interpreted_as_utc() -> None:
    assert parse_ts("2026-01-05T09:00:00") == "2026-01-05T09:00:00.000000Z"
    assert to_datetime("2026-01-05T09:00:00") == datetime(2026, 1, 5, 9, 0, tzinfo=UTC)


def test_naive_datetime_object_is_formatted_as_utc() -> None:
    assert format_ts(datetime(2026, 1, 5, 9, 0)) == "2026-01-05T09:00:00.000000Z"
    assert format_ts(datetime(2026, 1, 5, 9, 0, 0, 123456)) == "2026-01-05T09:00:00.123456Z"


def test_aware_datetime_object_is_converted_to_utc() -> None:
    value = datetime(2026, 1, 5, 9, 0, tzinfo=timezone(timedelta(hours=2)))

    assert parse_ts(value) == "2026-01-05T07:00:00.000000Z"
    assert format_ts(value) == "2026-01-05T07:00:00.000000Z"


def test_to_datetime_returns_an_aware_utc_value() -> None:
    for raw in ("2026-01-05T09:00:00", "2026-01-05T09:00:00+02:00", "01/05/2026 09:00"):
        value = to_datetime(raw)
        assert value is not None
        assert value.tzinfo is not None
        assert value.utcoffset() == timedelta(0)

    assert to_datetime("2026-01-05T09:00:00+02:00") == datetime(2026, 1, 5, 7, 0, tzinfo=UTC)


def test_sub_second_precision_survives_and_orders_as_text() -> None:
    early = parse_ts("2026-01-05T09:00:00.200Z")
    late = parse_ts("2026-01-05T09:00:00.700Z")

    assert early == "2026-01-05T09:00:00.200000Z"
    assert late == "2026-01-05T09:00:00.700000Z"
    assert early is not None and late is not None
    assert early < late


def test_second_precision_input_sorts_before_a_later_sub_second_update() -> None:
    second = parse_ts("2026-01-05T09:00:00Z")
    later = parse_ts("2026-01-05T09:00:00.200Z")

    assert second is not None and later is not None
    assert second < later
    assert parse_ts("2026-01-05T09:00:00.999999Z") < parse_ts("2026-01-05T09:00:01Z")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2024-02-29T00:00:00Z", "2024-02-29T00:00:00.000000Z"),
        ("2000-02-29T00:00:00Z", "2000-02-29T00:00:00.000000Z"),
    ],
)
def test_leap_days_are_accepted(raw: str, expected: str) -> None:
    assert parse_ts(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "2026-02-29T00:00:00Z",
        "1900-02-29T00:00:00Z",
        "2100-02-29T00:00:00Z",
    ],
)
def test_non_leap_february_29_is_rejected(raw: str) -> None:
    assert parse_ts(raw) is None


def test_the_last_representable_timestamp_round_trips() -> None:
    assert parse_ts("9999-12-31T23:59:59.999999Z") == "9999-12-31T23:59:59.999999Z"


@pytest.mark.parametrize(
    ("start", "seconds", "expected"),
    [
        ("2026-03-01T00:00:00Z", -86_400, "2026-02-28T00:00:00.000000Z"),
        ("2024-03-01T00:00:00Z", -86_400, "2024-02-29T00:00:00.000000Z"),
        ("2026-01-01T00:00:00Z", -1, "2025-12-31T23:59:59.000000Z"),
        ("2026-12-31T23:59:59Z", 1, "2027-01-01T00:00:00.000000Z"),
        ("2026-01-05T09:00:00Z", 0, "2026-01-05T09:00:00.000000Z"),
    ],
)
def test_shift_ts_crosses_calendar_boundaries(start: str, seconds: int, expected: str) -> None:
    assert shift_ts(start, seconds) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   ",
        "\t\n",
        "not-a-date",
        "None",
        "null",
        "nan",
        "2026-13-01T00:00:00Z",
        "2026-00-05T00:00:00Z",
        "2026-02-30T00:00:00Z",
        "2026-01-05T24:00:00Z",
        "2026-01-05T09:60:00Z",
        "2026-01-05T09:00:60Z",
        "2026-01-05T09:00:00+25:00",
        "2026-01-05T09:00:00+24:00",
        "2026-01-05T09:00:00Zjunk",
        "2026-01-05T09:00:00+02:00:00junk",
        "2026-01-05T09:00:00Z\x01",
        "\uff12\uff10\uff12\uff16-01-05",
        "2026-1-5",
    ],
)
def test_malformed_timestamps_return_none(raw: str) -> None:
    assert parse_ts(raw) is None


def test_parse_ts_none_is_none() -> None:
    assert parse_ts(None) is None


def test_to_datetime_rejects_malformed_values() -> None:
    assert to_datetime("2026-02-30T00:00:00Z") is None
    assert to_datetime("not-a-date") is None


def test_utcnow_iso_is_canonical_and_close_to_now() -> None:
    stamp = utcnow_iso()

    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", stamp)
    parsed = to_datetime(stamp)
    assert parsed is not None
    assert abs((parsed - datetime.now(UTC)).total_seconds()) < 60


@pytest.mark.xfail(
    strict=True,
    reason="an offset that pushes the instant outside year 1..9999 raises OverflowError; parse_ts promises None",
)
@pytest.mark.parametrize(
    "raw",
    [
        "0001-01-01T00:00:00+01:00",
        "9999-12-31T23:59:59-01:00",
    ],
)
def test_offsets_outside_the_representable_range_return_none(raw: str) -> None:
    assert parse_ts(raw) is None


@pytest.mark.xfail(
    strict=True,
    reason="strftime('%Y') does not zero-pad years below 1000, so the output is not the fixed-width YYYY form",
)
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("0001-01-01T00:00:00Z", "0001-01-01T00:00:00.000000Z"),
        ("0999-12-31T23:59:59Z", "0999-12-31T23:59:59.000000Z"),
    ],
)
def test_years_below_one_thousand_are_zero_padded(raw: str, expected: str) -> None:
    assert parse_ts(raw) == expected


def test_specs_are_declared_in_load_order() -> None:
    assert [spec.name for spec in SPECS] == ["customers", "orders"]
    assert SPECS == (CUSTOMERS, ORDERS)


def test_by_name_maps_every_spec_by_identity() -> None:
    assert set(BY_NAME) == {spec.name for spec in SPECS}
    assert len(BY_NAME) == len(SPECS)
    assert BY_NAME["customers"] is CUSTOMERS
    assert BY_NAME["orders"] is ORDERS
    assert tuple(BY_NAME[spec.name] for spec in SPECS) == SPECS


@pytest.mark.parametrize("spec", SPECS, ids=[spec.name for spec in SPECS])
def test_each_spec_declares_its_key_and_watermark_in_columns(spec: EntitySpec) -> None:
    assert spec.columns
    assert spec.natural_key in spec.columns
    assert spec.watermark_field in spec.columns
    assert len(set(spec.columns)) == len(spec.columns)
    assert all(column and column.strip() == column for column in spec.columns)
    assert spec.source_file.endswith(".csv")
    assert spec.target_table


@pytest.mark.parametrize("spec", SPECS, ids=[spec.name for spec in SPECS])
def test_required_columns_is_the_declared_tuple(spec: EntitySpec) -> None:
    assert isinstance(spec.required_columns, tuple)
    assert spec.required_columns == spec.columns


def test_required_columns_of_an_empty_spec_is_empty() -> None:
    spec = EntitySpec("empty", "empty.csv", "id", "empty", "updated_at", ())

    assert spec.required_columns == ()


def test_names_files_and_targets_are_unique() -> None:
    assert len({spec.name for spec in SPECS}) == len(SPECS)
    assert len({spec.source_file for spec in SPECS}) == len(SPECS)
    assert len({spec.target_table for spec in SPECS}) == len(SPECS)


def test_orders_carry_the_customer_reference() -> None:
    assert "customer_id" in ORDERS.columns
    assert "customer_id" in CUSTOMERS.columns


def test_specs_are_frozen() -> None:
    with pytest.raises(FrozenInstanceError):
        CUSTOMERS.name = "changed"

    custom = EntitySpec("x", "x.csv", "x_id", "x", "updated_at", ("x_id", "updated_at"))
    with pytest.raises(FrozenInstanceError):
        custom.name = "changed"


def test_specs_compare_and_hash_by_value() -> None:
    duplicate = EntitySpec(
        name=CUSTOMERS.name,
        source_file=CUSTOMERS.source_file,
        natural_key=CUSTOMERS.natural_key,
        target_table=CUSTOMERS.target_table,
        watermark_field=CUSTOMERS.watermark_field,
        columns=CUSTOMERS.columns,
    )

    assert duplicate == CUSTOMERS
    assert hash(duplicate) == hash(CUSTOMERS)
    assert len({CUSTOMERS, duplicate}) == 1

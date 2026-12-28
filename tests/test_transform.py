"""Transformation: normalisation, money parsing, duplicate collapsing."""

from __future__ import annotations

import pytest

from dip.entities import CUSTOMERS, ORDERS
from dip.models import RawRow
from dip.transform import (
    dedupe_latest,
    normalise_country,
    normalise_currency,
    normalise_customer,
    normalise_email,
    normalise_order,
    parse_amount_minor,
    parse_bool,
)


def customer(**overrides) -> RawRow:
    payload = {
        "customer_id": "C1",
        "email": "Ada@Example.COM",
        "full_name": "  Ada   Lovelace ",
        "country": "United States",
        "segment": "Enterprise",
        "is_deleted": "0",
        "created_at": "2026-01-05T09:00:00Z",
        "updated_at": "2026-01-05T09:00:00Z",
    }
    payload.update(overrides)
    return RawRow("customers", "crm.csv", 2, payload)


def order(**overrides) -> RawRow:
    payload = {
        "order_id": "O1",
        "customer_id": "C1",
        "amount": "1,299.50",
        "currency": "usd",
        "status": "PAID",
        "ordered_at": "2026-01-05T09:00:00Z",
        "updated_at": "2026-01-05T10:00:00Z",
    }
    payload.update(overrides)
    return RawRow("orders", "web.csv", 2, payload)


def test_customer_normalisation_produces_canonical_values() -> None:
    result = normalise_customer(customer())
    assert result.issues == []
    assert result.record["email"] == "ada@example.com"
    assert result.record["full_name"] == "Ada Lovelace"
    assert result.record["country"] == "US"
    assert result.record["segment"] == "enterprise"
    assert result.record["source_updated_at"] == "2026-01-05T09:00:00.000000Z"


@pytest.mark.parametrize(
    "raw,expected",
    [("us", "US"), ("USA", "US"), ("United States", "US"), ("uk", "GB"), ("de", "DE"),
     ("Germany", "DE"), ("xx", "XX")],
)
def test_country_aliases_map_to_iso_alpha2(raw: str, expected: str) -> None:
    assert normalise_country(raw) == expected


@pytest.mark.parametrize("raw", ["", None, "Atlantis", "   "])
def test_unknown_country_returns_none(raw: object) -> None:
    assert normalise_country(raw) is None


@pytest.mark.parametrize(
    "raw,expected", [("usd", "USD"), ("$", "USD"), ("US Dollar", "USD"), ("€", "EUR"),
                     ("gbp", "GBP"), ("¥", "JPY")],
)
def test_currency_aliases_map_to_iso_codes(raw: str, expected: str) -> None:
    assert normalise_currency(raw) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("1299", 129900),
        ("1,299.00", 129900),
        ("$45.10", 4510),
        ("(45.10)", -4510),
        ("-12", -1200),
        (" 12.5 ", 1250),
        ("0.005", 1),  # half-up rounding at the minor unit
    ],
)
def test_money_parsing_uses_integer_minor_units(raw: str, expected: int) -> None:
    assert parse_amount_minor(raw, "USD") == expected


@pytest.mark.parametrize("raw", ["", "abc", "1.2.3", None, "$", "--5"])
def test_unparseable_money_returns_none(raw: object) -> None:
    assert parse_amount_minor(raw, "USD") is None


def test_zero_decimal_currency_scale_is_respected() -> None:
    assert parse_amount_minor("1500", "JPY") == 1500
    assert parse_amount_minor("1500", "USD") == 150000


def test_bool_parsing_accepts_common_spellings() -> None:
    assert parse_bool("1") is True
    assert parse_bool("YES") is True
    assert parse_bool("0") is False
    assert parse_bool("") is False
    assert parse_bool("maybe") is None


def test_order_normalisation_reports_unparseable_cells_without_raising() -> None:
    result = normalise_order(order(amount="abc", updated_at="nope"))
    codes = {issue.code for issue in result.issues}
    assert codes == {"E_BAD_AMOUNT", "E_BAD_TIMESTAMP"}
    assert result.has_errors


def test_currency_enablement_is_a_validation_concern_not_a_parsing_one() -> None:
    """Transform maps ``XYZ`` to a structurally valid code; validation decides whether
    the business accepts it. Separating the two keeps the error message accurate."""
    result = normalise_order(order(currency="XYZ"))
    assert result.issues == []
    assert result.record["currency"] == "XYZ"


def test_order_status_is_case_folded() -> None:
    assert normalise_order(order(status="Shipped")).record["status"] == "shipped"


def test_duplicate_collapsing_keeps_the_newest_version() -> None:
    older = customer(customer_id="C9", segment="smb", updated_at="2026-01-05T09:00:00Z")
    newer = customer(customer_id="C9", segment="enterprise", updated_at="2026-01-06T09:00:00Z")
    kept, dropped = dedupe_latest([newer, older], CUSTOMERS.natural_key, CUSTOMERS.watermark_field)
    assert dropped == 1
    assert len(kept) == 1
    assert kept[0].payload["segment"] == "enterprise"


def test_duplicate_collapsing_breaks_ties_on_source_position() -> None:
    first = RawRow("customers", "crm.csv", 2, dict(customer().payload))
    second = RawRow("customers", "crm.csv", 7, dict(customer().payload))
    second.payload["segment"] = "midmarket"
    kept, dropped = dedupe_latest([first, second], CUSTOMERS.natural_key, CUSTOMERS.watermark_field)
    assert dropped == 1
    assert kept[0].source_row == 7, "the later row in the file wins a timestamp tie"


def test_dedupe_is_order_independent() -> None:
    rows = [
        customer(customer_id="C1", updated_at="2026-01-05T09:00:00Z"),
        customer(customer_id="C2", updated_at="2026-01-05T10:00:00Z"),
        customer(customer_id="C1", updated_at="2026-01-05T11:00:00Z"),
    ]
    forward, _ = dedupe_latest(rows, "customer_id", "updated_at")
    backward, _ = dedupe_latest(list(reversed(rows)), "customer_id", "updated_at")
    assert [row.payload for row in forward] == [row.payload for row in backward]


def test_email_normalisation_lowercases_and_trims() -> None:
    assert normalise_email("  Ada@Example.COM ") == "ada@example.com"


def test_order_transformer_exposes_expected_fields() -> None:
    record = normalise_order(order()).record
    assert record["amount_minor"] == 129950
    assert record["currency"] == "USD"
    assert record["_key"] == "O1"
    assert set(ORDERS.columns) <= set(order().payload)

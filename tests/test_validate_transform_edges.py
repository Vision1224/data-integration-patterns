"""Exact boundary behaviour for transform and validate.

Every assertion names the value the boundary must produce, not merely that an
issue exists. The strict xfails pin defects that are present in the code today;
fixing one turns its test into an unexpected pass that asks for the mark to be
removed.
"""

from __future__ import annotations

import pytest

from dip.models import ERROR, WARNING, Issue, RawRow
from dip.transform import (
    SEGMENTS,
    clean_text,
    dedupe_latest,
    normalise_country,
    normalise_currency,
    normalise_customer,
    normalise_email,
    normalise_order,
    parse_amount_minor,
    parse_bool,
)
from dip.validate import (
    ORDER_STATUSES,
    SUPPORTED_CURRENCIES,
    ValidationContext,
    has_errors,
    merge_issues,
    validate,
)


def customer_payload(**overrides) -> dict:
    payload = {
        "customer_id": "C1",
        "email": "ada@example.com",
        "full_name": "Ada Lovelace",
        "country": "US",
        "segment": "smb",
        "is_deleted": "0",
        "created_at": "2026-01-05T09:00:00Z",
        "updated_at": "2026-01-05T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def order_payload(**overrides) -> dict:
    payload = {
        "order_id": "O1",
        "customer_id": "C1",
        "amount": "10.00",
        "currency": "USD",
        "status": "paid",
        "ordered_at": "2026-01-05T09:00:00Z",
        "updated_at": "2026-01-05T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def customer_record(**overrides) -> dict:
    return normalise_customer(RawRow("customers", "crm.csv", 2, customer_payload(**overrides))).record


def order_record(**overrides) -> dict:
    return normalise_order(RawRow("orders", "web.csv", 2, order_payload(**overrides))).record


def customer_record_raw(**overrides) -> dict:
    record = customer_record()
    record.update(overrides)
    return record


def order_record_raw(**overrides) -> dict:
    record = order_record()
    record.update(overrides)
    return record


def customer_context() -> ValidationContext:
    ctx = ValidationContext()
    ctx.remember("C1")
    return ctx


def codes(issues) -> list[str]:
    return [issue.code for issue in issues]


# --------------------------------------------------------------------------- text


def test_clean_text_collapses_whitespace_and_trims_both_ends() -> None:
    assert clean_text(None) == ""
    assert clean_text("   ") == ""
    assert clean_text("  a\t b\n c  ") == "a b c"
    assert clean_text(42) == "42"


def test_email_normalisation_lowercases_and_trims() -> None:
    assert normalise_email("  Ada@Example.COM ") == "ada@example.com"
    assert normalise_email(None) == ""


# ------------------------------------------------------------------------ country


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("USA.", "US"),
        ("gb.", "GB"),
        (" United States of America ", "US"),
        ("Deutschland", "DE"),
        ("the Netherlands", "NL"),
        ("xx", "XX"),
        ("A1", None),
        ("ABC", None),
        ("X", None),
        ("", None),
        (None, None),
        ("   ", None),
    ],
)
def test_country_aliases_and_structural_boundaries(raw: object, expected: str | None) -> None:
    assert normalise_country(raw) == expected


# ----------------------------------------------------------------------- currency


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("$", "USD"),
        ("US Dollar", "USD"),
        ("€", "EUR"),
        ("£", "GBP"),
        ("Pound Sterling", "GBP"),
        ("¥", "JPY"),
        ("₹", "INR"),
        ("R$", "BRL"),
        ("usd", "USD"),
        ("XYZ", "XYZ"),
        ("US", None),
        ("USDD", None),
        ("123", None),
        ("usd.", None),
        ("", None),
        (None, None),
    ],
)
def test_currency_aliases_and_structural_boundaries(raw: object, expected: str | None) -> None:
    assert normalise_currency(raw) == expected


# --------------------------------------------------------------------------- bool


@pytest.mark.parametrize("raw", ["1", "true", "t", "yes", "y", "TRUE", " Yes "])
def test_bool_true_spellings(raw: str) -> None:
    assert parse_bool(raw) is True


@pytest.mark.parametrize("raw", ["0", "false", "f", "no", "n", "", None, "   ", "FALSE"])
def test_bool_false_spellings(raw: object) -> None:
    assert parse_bool(raw) is False


@pytest.mark.parametrize("raw", ["maybe", "2", "true!", "0.0", "1.0"])
def test_bool_unrecognised_spellings(raw: str) -> None:
    assert parse_bool(raw) is None


# -------------------------------------------------------------------------- money


@pytest.mark.parametrize(
    ("raw", "currency", "expected"),
    [
        ("1500", "JPY", 1500),
        ("1500", "USD", 150000),
        ("1500", "BHD", 1500000),
        ("1500", None, 150000),
        ("1500", "usd", 150000),
        ("1500.4", "JPY", 1500),
        ("1500.5", "JPY", 1501),
        ("0.004", "USD", 0),
        ("0.005", "USD", 1),
        ("-0.005", "USD", -1),
        ("1.2344", "BHD", 1234),
        ("1.2345", "BHD", 1235),
        ("0", "USD", 0),
    ],
)
def test_money_scales_and_half_up_rounding(
    raw: str, currency: str | None, expected: int
) -> None:
    assert parse_amount_minor(raw, currency) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1299", 129900),
        ("1,299.00", 129900),
        ("$1,299.00", 129900),
        ("$45.10", 4510),
        ("(45.10)", -4510),
        ("-$5.00", -500),
        ("$-5.00", -500),
        (" 12.5 ", 1250),
    ],
)
def test_money_accepted_shapes(raw: str, expected: int) -> None:
    assert parse_amount_minor(raw, "USD") == expected


@pytest.mark.parametrize(
    "raw",
    ["", "   ", None, "$", ".", "-", "-.", "1.2.3", "abc", "--5", "1-2", "()", "(-)"],
)
def test_money_rejects_unparseable_values(raw: object) -> None:
    assert parse_amount_minor(raw, "USD") is None


# --------------------------------------------------------------- customer records


def test_customer_record_is_exactly_normalised() -> None:
    result = normalise_customer(
        RawRow(
            "customers",
            "crm.csv",
            2,
            customer_payload(
                customer_id="  C1  ",
                email="  Ada@Example.COM ",
                full_name="  Ada   Lovelace ",
                country="United States",
                segment="Enterprise",
                is_deleted="YES",
                created_at="2026-01-05T09:00:00Z",
                updated_at="2026-01-05T10:00:00.250Z",
            ),
        )
    )

    assert result.issues == []
    assert result.record == {
        "_key": "C1",
        "customer_id": "C1",
        "email": "ada@example.com",
        "full_name": "Ada Lovelace",
        "country": "US",
        "segment": "enterprise",
        "is_deleted": 1,
        "source_created_at": "2026-01-05T09:00:00.000000Z",
        "source_updated_at": "2026-01-05T10:00:00.250000Z",
    }


def test_customer_missing_key_and_bad_timestamps_are_reported_exactly() -> None:
    result = normalise_customer(
        RawRow(
            "customers",
            "crm.csv",
            2,
            customer_payload(customer_id="", created_at="bad", updated_at="worse"),
        )
    )

    assert [(issue.code, issue.field, issue.message) for issue in result.issues] == [
        ("E_MISSING_KEY", "customer_id", "customer_id is empty"),
        ("E_BAD_TIMESTAMP", "created_at", "unparseable created_at 'bad'"),
        ("E_BAD_TIMESTAMP", "updated_at", "unparseable updated_at 'worse'"),
    ]
    assert result.record["_key"] == ""
    assert result.record["customer_id"] == ""
    assert result.record["source_created_at"] is None
    assert result.record["source_updated_at"] is None
    assert result.has_errors


def test_customer_empty_optional_fields_become_none() -> None:
    result = normalise_customer(
        RawRow("customers", "crm.csv", 2, customer_payload(country="", segment=""))
    )

    assert result.issues == []
    assert result.record["country"] is None
    assert result.record["segment"] is None


@pytest.mark.parametrize(
    ("raw", "expected"), [("1", 1), ("true", 1), ("YES", 1), ("0", 0), ("false", 0), ("", 0), ("no", 0)]
)
def test_customer_is_deleted_boundaries(raw: str, expected: int) -> None:
    result = normalise_customer(
        RawRow("customers", "crm.csv", 2, customer_payload(is_deleted=raw))
    )

    assert result.record["is_deleted"] == expected


def test_customer_unknown_country_and_segment_are_kept_for_validation() -> None:
    result = normalise_customer(
        RawRow("customers", "crm.csv", 2, customer_payload(country="Atlantis", segment="PLATINUM"))
    )

    assert result.issues == []
    assert result.record["country"] is None
    assert result.record["segment"] == "platinum"


# ------------------------------------------------------------------ order records


def test_order_record_is_exactly_normalised() -> None:
    result = normalise_order(
        RawRow(
            "orders",
            "web.csv",
            2,
            order_payload(
                order_id=" O1 ",
                customer_id=" C1 ",
                amount="$1,299.50",
                currency="usd",
                status="PAID",
                ordered_at="2026-01-05T09:00:00Z",
                updated_at="2026-01-05T10:00:00Z",
            ),
        )
    )

    assert result.issues == []
    assert result.record == {
        "_key": "O1",
        "order_id": "O1",
        "customer_id": "C1",
        "amount_minor": 129950,
        "currency": "USD",
        "status": "paid",
        "ordered_at": "2026-01-05T09:00:00.000000Z",
        "source_updated_at": "2026-01-05T10:00:00.000000Z",
    }


def test_order_amount_scale_follows_the_parsed_currency() -> None:
    assert normalise_order(
        RawRow("orders", "web.csv", 2, order_payload(amount="1500", currency="JPY"))
    ).record["amount_minor"] == 1500
    assert normalise_order(
        RawRow("orders", "web.csv", 2, order_payload(amount="1.2345", currency="BHD"))
    ).record["amount_minor"] == 1235
    assert normalise_order(
        RawRow("orders", "web.csv", 2, order_payload(amount="1500", currency="XYZ"))
    ).record["amount_minor"] == 150000


def test_order_invalid_currency_is_reported_and_the_amount_uses_the_default_scale() -> None:
    result = normalise_order(
        RawRow("orders", "web.csv", 2, order_payload(amount="1500", currency="US"))
    )

    assert [(issue.code, issue.field, issue.message) for issue in result.issues] == [
        ("E_UNSUPPORTED_CURRENCY", "currency", "unrecognised currency 'US'")
    ]
    assert result.record["currency"] is None
    assert result.record["amount_minor"] == 150000


def test_order_missing_key_reference_and_bad_cells_are_reported_in_rule_order() -> None:
    result = normalise_order(
        RawRow(
            "orders",
            "web.csv",
            2,
            order_payload(
                order_id="",
                customer_id="",
                amount="abc",
                currency="US",
                status="paid",
                ordered_at="bad",
                updated_at="worse",
            ),
        )
    )

    assert [(issue.code, issue.field, issue.message) for issue in result.issues] == [
        ("E_MISSING_KEY", "order_id", "order_id is empty"),
        ("E_MISSING_REF", "customer_id", "customer_id is empty"),
        ("E_UNSUPPORTED_CURRENCY", "currency", "unrecognised currency 'US'"),
        ("E_BAD_AMOUNT", "amount", "unparseable amount 'abc'"),
        ("E_BAD_TIMESTAMP", "ordered_at", "unparseable ordered_at 'bad'"),
        ("E_BAD_TIMESTAMP", "updated_at", "unparseable updated_at 'worse'"),
    ]
    assert result.record["amount_minor"] is None
    assert result.record["currency"] is None
    assert result.record["ordered_at"] is None
    assert result.record["source_updated_at"] is None
    assert result.has_errors


@pytest.mark.parametrize(("raw", "expected"), [("Shipped", "shipped"), ("  PAID  ", "paid"), ("", "")])
def test_order_status_is_lowercased(raw: str, expected: str) -> None:
    result = normalise_order(RawRow("orders", "web.csv", 2, order_payload(status=raw)))

    assert result.record["status"] == expected


# ------------------------------------------------------------------------ dedupe


def test_dedupe_empty_and_single_inputs() -> None:
    assert dedupe_latest([], "customer_id", "updated_at") == ([], 0)

    rows = [RawRow("customers", "crm.csv", 2, customer_payload())]
    kept, dropped = dedupe_latest(rows, "customer_id", "updated_at")
    assert kept == rows
    assert dropped == 0


def test_dedupe_newest_wins_in_either_input_order() -> None:
    older = RawRow("customers", "crm.csv", 2, customer_payload(segment="smb", updated_at="2026-01-05T09:00:00Z"))
    newer = RawRow(
        "customers", "crm.csv", 3, customer_payload(segment="enterprise", updated_at="2026-01-05T10:00:00Z")
    )

    for rows in ([older, newer], [newer, older]):
        kept, dropped = dedupe_latest(rows, "customer_id", "updated_at")
        assert dropped == 1
        assert [row.payload["segment"] for row in kept] == ["enterprise"]


def test_dedupe_ties_break_on_the_higher_source_row() -> None:
    first = RawRow("customers", "crm.csv", 2, customer_payload(segment="smb"))
    second = RawRow("customers", "crm.csv", 7, customer_payload(segment="midmarket"))

    kept, dropped = dedupe_latest([first, second], "customer_id", "updated_at")

    assert dropped == 1
    assert [row.source_row for row in kept] == [7]
    assert kept[0].payload["segment"] == "midmarket"


def test_dedupe_an_invalid_timestamp_loses_to_a_valid_one() -> None:
    bad = RawRow("customers", "crm.csv", 9, customer_payload(segment="bad", updated_at="not-a-time"))
    good = RawRow("customers", "crm.csv", 2, customer_payload(segment="good", updated_at="2026-01-05T09:00:00Z"))

    kept, dropped = dedupe_latest([bad, good], "customer_id", "updated_at")

    assert dropped == 1
    assert [row.payload["segment"] for row in kept] == ["good"]


def test_dedupe_all_invalid_timestamps_fall_back_to_the_source_row() -> None:
    first = RawRow("customers", "crm.csv", 2, customer_payload(segment="a", updated_at="bad"))
    second = RawRow("customers", "crm.csv", 5, customer_payload(segment="b", updated_at="worse"))

    kept, dropped = dedupe_latest([first, second], "customer_id", "updated_at")

    assert dropped == 1
    assert [row.source_row for row in kept] == [5]


def test_dedupe_keeps_distinct_keys_sorted_by_source_row() -> None:
    rows = [
        RawRow("customers", "crm.csv", 5, customer_payload(customer_id="C2")),
        RawRow("customers", "crm.csv", 2, customer_payload(customer_id="C1")),
    ]

    kept, dropped = dedupe_latest(rows, "customer_id", "updated_at")

    assert dropped == 0
    assert [row.source_row for row in kept] == [2, 5]
    assert [row.payload["customer_id"] for row in kept] == ["C1", "C2"]


def test_dedupe_strips_whitespace_from_the_key() -> None:
    first = RawRow("customers", "crm.csv", 2, customer_payload(customer_id=" C1 "))
    second = RawRow("customers", "crm.csv", 3, customer_payload(customer_id="C1"))

    kept, dropped = dedupe_latest([first, second], "customer_id", "updated_at")

    assert dropped == 1
    assert [row.source_row for row in kept] == [3]


# ---------------------------------------------------------------------- validate


def test_clean_customer_and_order_pass() -> None:
    ctx = customer_context()

    assert validate("customers", customer_record(), ctx) == []
    assert validate("orders", order_record(), ctx) == []


def test_customer_failures_are_reported_in_rule_order_with_exact_messages() -> None:
    record = customer_record(
        customer_id="",
        email="",
        full_name="",
        country="",
        created_at="2026-01-06T00:00:00Z",
        updated_at="2026-01-05T00:00:00Z",
    )

    issues = validate("customers", record, ValidationContext())

    assert [(issue.code, issue.field, issue.message, issue.severity) for issue in issues] == [
        ("E_MISSING_KEY", "customer_id", "customer_id is required", ERROR),
        ("E_BAD_EMAIL", "email", "email is empty", ERROR),
        ("E_MISSING_NAME", "full_name", "full_name is required", ERROR),
        ("E_UNKNOWN_COUNTRY", "country", "country could not be mapped to ISO-3166", ERROR),
        ("E_TIMESTAMP_ORDER", "created_at", "created_at is after updated_at", ERROR),
    ]


@pytest.mark.parametrize(
    ("email", "valid"),
    [
        ("a@b.co", True),
        ("a@b.company", True),
        ("a@b.CO", True),
        ("a@b.c", False),
        ("a@b.c0", False),
        ("a b@c.de", False),
        ("a@b.co.", False),
    ],
)
def test_email_boundaries(email: str, valid: bool) -> None:
    issues = validate("customers", customer_record_raw(email=email), ValidationContext())

    assert (issues == []) is valid
    if not valid:
        assert codes(issues) == ["E_BAD_EMAIL"]


@pytest.mark.parametrize(
    ("country", "expected_codes", "message"),
    [
        ("US", [], None),
        ("GB", [], None),
        ("", ["E_UNKNOWN_COUNTRY"], "country could not be mapped to ISO-3166"),
        (None, ["E_UNKNOWN_COUNTRY"], "country could not be mapped to ISO-3166"),
        ("USA", ["E_UNKNOWN_COUNTRY"], "invalid country code 'USA'"),
        ("U1", ["E_UNKNOWN_COUNTRY"], "invalid country code 'U1'"),
        ("U", ["E_UNKNOWN_COUNTRY"], "invalid country code 'U'"),
        ("US1", ["E_UNKNOWN_COUNTRY"], "invalid country code 'US1'"),
    ],
)
def test_country_validation_boundaries(
    country: str | None, expected_codes: list[str], message: str | None
) -> None:
    issues = validate("customers", customer_record_raw(country=country), ValidationContext())

    assert codes(issues) == expected_codes
    if message is not None:
        assert issues[0].message == message


@pytest.mark.parametrize(
    ("segment", "expected_codes"),
    [
        (None, []),
        ("enterprise", []),
        ("midmarket", []),
        ("smb", []),
        ("platinum", ["W_UNKNOWN_SEGMENT"]),
        ("", ["W_UNKNOWN_SEGMENT"]),
        ("Enterprise", ["W_UNKNOWN_SEGMENT"]),
    ],
)
def test_segment_boundaries_are_warnings(segment: str | None, expected_codes: list[str]) -> None:
    issues = validate("customers", customer_record_raw(segment=segment), ValidationContext())

    assert codes(issues) == expected_codes
    if issues:
        assert issues[0].severity == WARNING
        assert issues[0].message == f"unmapped segment {segment!r}"
    assert not has_errors(issues)


@pytest.mark.parametrize(
    ("created", "updated", "expected"),
    [
        ("2026-01-05T09:00:00.000000Z", "2026-01-05T09:00:00.000000Z", []),
        ("2026-01-05T09:00:00.000000Z", "2026-01-05T09:00:00.000001Z", []),
        ("2026-01-05T09:00:00.000001Z", "2026-01-05T09:00:00.000000Z", ["E_TIMESTAMP_ORDER"]),
        ("", "2026-01-05T09:00:00.000000Z", ["E_BAD_TIMESTAMP"]),
        ("2026-01-05T09:00:00.000000Z", "", ["E_BAD_TIMESTAMP"]),
        ("", "", ["E_BAD_TIMESTAMP", "E_BAD_TIMESTAMP"]),
    ],
)
def test_customer_timestamp_boundaries(created: str, updated: str, expected: list[str]) -> None:
    record = customer_record_raw(
        source_created_at=created or None, source_updated_at=updated or None
    )

    issues = validate("customers", record, ValidationContext())

    assert codes(issues) == expected
    if expected == ["E_BAD_TIMESTAMP"]:
        missing = "source_created_at" if not created else "source_updated_at"
        assert issues[0].field == missing
        assert issues[0].message == f"{missing} is not a valid timestamp"
    if expected == ["E_TIMESTAMP_ORDER"]:
        assert issues[0].field == "created_at"


@pytest.mark.parametrize(
    ("ordered", "updated", "expected"),
    [
        ("2026-01-05T09:00:00.000000Z", "2026-01-05T09:00:00.000000Z", []),
        ("2026-01-05T09:00:00.000001Z", "2026-01-05T09:00:00.000000Z", ["E_TIMESTAMP_ORDER"]),
        ("", "2026-01-05T09:00:00.000000Z", ["E_BAD_TIMESTAMP"]),
        ("2026-01-05T09:00:00.000000Z", "", ["E_BAD_TIMESTAMP"]),
        ("", "", ["E_BAD_TIMESTAMP", "E_BAD_TIMESTAMP"]),
    ],
)
def test_order_timestamp_boundaries(ordered: str, updated: str, expected: list[str]) -> None:
    record = order_record_raw(ordered_at=ordered or None, source_updated_at=updated or None)

    issues = validate("orders", record, customer_context())

    assert codes(issues) == expected
    if expected == ["E_BAD_TIMESTAMP"]:
        missing = "ordered_at" if not ordered else "source_updated_at"
        assert issues[0].field == missing
        assert issues[0].message == f"{missing} is not a valid timestamp"
    if expected == ["E_TIMESTAMP_ORDER"]:
        assert issues[0].field == "ordered_at"


@pytest.mark.parametrize(
    ("amount", "expected_codes", "message"),
    [
        (1, [], None),
        (2, [], None),
        (0, ["E_BAD_AMOUNT"], "amount must be positive, got 0 minor units"),
        (-100, ["E_BAD_AMOUNT"], "amount must be positive, got -100 minor units"),
        (None, ["E_BAD_AMOUNT"], "amount could not be parsed"),
    ],
)
def test_amount_boundaries(
    amount: int | None, expected_codes: list[str], message: str | None
) -> None:
    issues = validate("orders", order_record_raw(amount_minor=amount), customer_context())

    assert codes(issues) == expected_codes
    if message is not None:
        assert issues[0].message == message


# Written out so that dropping a currency or status from the code fails here.
EXPECTED_CURRENCIES = {"AUD", "BRL", "CAD", "CHF", "EUR", "GBP", "INR", "JPY", "SEK", "USD"}
EXPECTED_STATUSES = {"cancelled", "delivered", "paid", "pending", "refunded", "shipped"}


def test_the_supported_currencies_and_statuses_are_the_expected_ones() -> None:
    assert set(SUPPORTED_CURRENCIES) == EXPECTED_CURRENCIES
    assert set(ORDER_STATUSES) == EXPECTED_STATUSES


@pytest.mark.parametrize("currency", sorted(EXPECTED_CURRENCIES))
def test_every_supported_currency_is_accepted(currency: str) -> None:
    assert validate("orders", order_record_raw(currency=currency), customer_context()) == []


@pytest.mark.parametrize(
    ("currency", "message"),
    [
        ("XYZ", "currency XYZ is not enabled"),
        ("", "currency is empty or unrecognised"),
        (None, "currency is empty or unrecognised"),
    ],
)
def test_currency_boundaries(currency: str | None, message: str) -> None:
    issues = validate("orders", order_record_raw(currency=currency), customer_context())

    assert codes(issues) == ["E_UNSUPPORTED_CURRENCY"]
    assert issues[0].field == "currency"
    assert issues[0].message == message


@pytest.mark.parametrize("status", sorted(EXPECTED_STATUSES))
def test_every_supported_status_is_accepted(status: str) -> None:
    assert validate("orders", order_record_raw(status=status), customer_context()) == []


@pytest.mark.parametrize(
    ("status", "message"),
    [
        ("teleported", "unknown order status 'teleported'"),
        ("PAID", "unknown order status 'PAID'"),
        ("", "unknown order status ''"),
        (None, "unknown order status None"),
    ],
)
def test_status_boundaries(status: str | None, message: str) -> None:
    issues = validate("orders", order_record_raw(status=status), customer_context())

    assert codes(issues) == ["E_BAD_STATUS"]
    assert issues[0].field == "status"
    assert issues[0].message == message


def test_order_key_and_reference_boundaries() -> None:
    ctx = customer_context()

    assert codes(validate("orders", order_record_raw(order_id=""), ctx)) == ["E_MISSING_KEY"]
    assert codes(validate("orders", order_record_raw(customer_id=""), ctx)) == ["E_MISSING_REF"]

    orphan = validate("orders", order_record_raw(customer_id="C404"), ValidationContext())
    assert [(issue.code, issue.field, issue.message) for issue in orphan] == [
        ("E_ORPHAN_CUSTOMER", "customer_id", "customer 'C404' does not exist in the warehouse")
    ]

    pending = ValidationContext()
    pending.remember("C2")
    assert validate("orders", order_record_raw(customer_id="C2"), pending) == []


def test_customer_exists_cache_and_remember_boundaries() -> None:
    ctx = ValidationContext()

    assert ctx.customer_exists("C1") is False
    assert ctx.customer_exists("C1") is False
    ctx.remember("C1")
    assert ctx.customer_exists("C1") is True

    assert ctx.customer_exists("") is False
    ctx.remember("")
    assert ctx.customer_exists("") is False


def test_merge_issues_keeps_one_issue_per_full_signature() -> None:
    first = Issue("E", "f", "m")
    same = Issue("E", "f", "m")
    other_message = Issue("E", "f", "m2")
    other_field = Issue("E", "g", "m")

    assert merge_issues([first], [same]) == [first]
    assert merge_issues([first], [other_message]) == [first, other_message]
    assert merge_issues([first], [other_field]) == [first, other_field]
    assert merge_issues() == []
    assert merge_issues([], []) == []


def test_has_errors_boundaries() -> None:
    warning = Issue("W", "f", "m", WARNING)
    error = Issue("E", "f", "m")

    assert has_errors([]) is False
    assert has_errors([warning]) is False
    assert has_errors([error]) is True
    assert has_errors([warning, error]) is True


def test_issue_default_severity_is_error() -> None:
    assert Issue("E", "f", "m").severity == ERROR
    assert Issue("W", "f", "m", WARNING).severity == WARNING


def test_every_declared_segment_is_accepted_by_validation() -> None:
    for segment in sorted(SEGMENTS):
        assert validate("customers", customer_record_raw(segment=segment), ValidationContext()) == []


# ------------------------------------------------------------- known defects


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="rstrip('.') strips the dot the alias table keys on, so 'U.S.' and 'U.S.A.' never match",
)
@pytest.mark.parametrize(
    ("raw", "expected"), [("U.S.", "US"), ("U.S.A.", "US"), ("u.s.", "US"), ("u.s.a.", "US")]
)
def test_dotted_us_aliases_are_recognised(raw: str, expected: str) -> None:
    assert normalise_country(raw) == expected


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="an explicit minus inside accounting parentheses is negated twice and becomes positive",
)
def test_accounting_parentheses_do_not_flip_an_explicit_minus() -> None:
    assert parse_amount_minor("(-5.00)", "USD") == -500


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="non-numeric characters are stripped, so malformed money becomes a different number",
)
@pytest.mark.parametrize("raw", ["1e3", "12abc34", "(45.10"])
def test_malformed_money_is_not_reinterpreted(raw: str) -> None:
    assert parse_amount_minor(raw, "USD") is None


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="two non-ASCII letters are returned as an ISO alpha-2 code and pass validation",
)
@pytest.mark.parametrize("raw", ["日本", "ÜS"])
def test_non_ascii_country_is_not_an_iso_code(raw: str) -> None:
    assert normalise_country(raw) is None


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="isalpha() accepts non-ASCII letters, so a two-character non-ASCII country passes validation",
)
def test_non_ascii_country_fails_validation() -> None:
    issues = validate("customers", customer_record_raw(country="日本"), ValidationContext())

    assert codes(issues) == ["E_UNKNOWN_COUNTRY"]


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="EMAIL_RE allows consecutive dots in the domain, so 'a@b..de' passes validation",
)
def test_consecutive_dots_in_the_email_domain_are_rejected() -> None:
    issues = validate("customers", customer_record_raw(email="a@b..de"), ValidationContext())

    assert codes(issues) == ["E_BAD_EMAIL"]

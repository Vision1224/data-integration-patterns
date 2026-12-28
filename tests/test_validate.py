"""Validation rules, including the referential check that needs the warehouse."""

from __future__ import annotations

import pytest

from dip import db, schema
from dip.models import RawRow
from dip.transform import normalise_customer, normalise_order
from dip.validate import ValidationContext, has_errors, merge_issues, validate


@pytest.fixture
def conn(tmp_path):
    connection = db.connect(tmp_path / "v.db")
    schema.init_db(connection)
    yield connection
    connection.close()


def customer_record(**overrides) -> dict:
    payload = {
        "customer_id": "C1",
        "email": "ada@example.com",
        "full_name": "Ada Lovelace",
        "country": "GB",
        "segment": "enterprise",
        "is_deleted": "0",
        "created_at": "2026-01-05T09:00:00Z",
        "updated_at": "2026-01-05T10:00:00Z",
    }
    payload.update(overrides)
    return normalise_customer(RawRow("customers", "crm.csv", 2, payload)).record


def order_record(**overrides) -> dict:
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
    return normalise_order(RawRow("orders", "web.csv", 2, payload)).record


def codes(issues) -> set[str]:
    return {issue.code for issue in issues}


def test_a_clean_customer_passes(conn) -> None:
    assert validate("customers", customer_record(), ValidationContext(conn=conn)) == []


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({"email": ""}, "E_BAD_EMAIL"),
        ({"email": "not-an-email"}, "E_BAD_EMAIL"),
        ({"full_name": ""}, "E_MISSING_NAME"),
        ({"country": "Atlantis"}, "E_UNKNOWN_COUNTRY"),
        ({"created_at": "2026-01-06T00:00:00Z"}, "E_TIMESTAMP_ORDER"),
    ],
)
def test_customer_rules_reject_bad_records(conn, overrides, expected) -> None:
    issues = validate("customers", customer_record(**overrides), ValidationContext(conn=conn))
    assert expected in codes(issues)
    assert has_errors(issues)


def test_unknown_segment_is_only_a_warning(conn) -> None:
    issues = validate("customers", customer_record(segment="platinum"), ValidationContext(conn=conn))
    assert codes(issues) == {"W_UNKNOWN_SEGMENT"}
    assert not has_errors(issues)


def test_order_for_unknown_customer_is_an_orphan(conn) -> None:
    issues = validate("orders", order_record(customer_id="C404"), ValidationContext(conn=conn))
    assert "E_ORPHAN_CUSTOMER" in codes(issues)


def test_order_reference_is_satisfied_by_a_customer_in_the_warehouse(conn) -> None:
    conn.execute(
        "INSERT INTO customers (customer_id, email, full_name, country, segment, is_deleted,"
        " source_created_at, source_updated_at, content_hash, first_seen_run, last_seen_run,"
        " last_batch_id, loaded_at) VALUES ('C1','a@b.co','A B','GB','smb',0,"
        "'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','h','r','r','b','2026-01-01T00:00:00Z')"
    )
    assert validate("orders", order_record(), ValidationContext(conn=conn)) == []


def test_order_reference_can_be_satisfied_by_a_pending_key(conn) -> None:
    ctx = ValidationContext(conn=conn)
    ctx.remember("C1")
    assert validate("orders", order_record(), ctx) == []


def test_referential_lookup_is_cached(conn) -> None:
    conn.execute(
        "INSERT INTO customers (customer_id, email, full_name, country, segment, is_deleted,"
        " source_created_at, source_updated_at, content_hash, first_seen_run, last_seen_run,"
        " last_batch_id, loaded_at) VALUES ('C1','a@b.co','A B','GB','smb',0,"
        "'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','h','r','r','b','2026-01-01T00:00:00Z')"
    )
    ctx = ValidationContext(conn=conn)
    assert validate("orders", order_record(), ctx) == []
    conn.execute("DELETE FROM customers")
    assert validate("orders", order_record(), ctx) == [], "second check is served from the memo"


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({"currency": "XYZ"}, "E_UNSUPPORTED_CURRENCY"),
        ({"amount": "-15.00"}, "E_BAD_AMOUNT"),
        ({"amount": "abc"}, "E_BAD_AMOUNT"),
        ({"amount": "0"}, "E_BAD_AMOUNT"),
        ({"status": "teleported"}, "E_BAD_STATUS"),
        ({"ordered_at": "2026-02-01T00:00:00Z"}, "E_TIMESTAMP_ORDER"),
    ],
)
def test_order_rules_reject_bad_records(conn, overrides, expected) -> None:
    issues = validate("orders", order_record(**overrides), ValidationContext(conn=conn))
    assert expected in codes(issues)


def test_missing_key_is_reported_for_both_entities(conn) -> None:
    assert "E_MISSING_KEY" in codes(
        validate("customers", customer_record(customer_id=""), ValidationContext(conn=conn))
    )
    assert "E_MISSING_KEY" in codes(
        validate("orders", order_record(order_id=""), ValidationContext(conn=conn))
    )


def test_merge_issues_deduplicates_identical_findings(conn) -> None:
    issues = validate("customers", customer_record(segment="platinum"), ValidationContext(conn=conn))
    merged = merge_issues(issues, issues)
    assert len(merged) == len(issues)

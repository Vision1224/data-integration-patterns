"""Validation: business rules applied to already-normalised records.

Rules are plain functions with the signature ``(record, ctx) -> list[Issue]``.
They are cheap to read, easy to unit test in isolation, and adding a rule is a
one-line change to the per-entity rule tuple - no framework required.

A record with at least one ``error``-severity issue is rejected and quarantined
with its full payload. Warnings never block a load.
"""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass, field
from typing import Callable, Iterable

from .models import ERROR, WARNING, Issue
from .transform import SEGMENTS

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$")

SUPPORTED_CURRENCIES = frozenset(
    {"USD", "EUR", "GBP", "JPY", "CAD", "AUD", "CHF", "SEK", "INR", "BRL"}
)
ORDER_STATUSES = frozenset(
    {"pending", "paid", "shipped", "delivered", "cancelled", "refunded"}
)


@dataclass
class ValidationContext:
    """Everything a rule may need that is not on the record itself.

    ``customer_exists`` is memoised per run: an order feed of 10k rows costs one
    lookup per distinct customer, not one per order.
    """

    conn: sqlite3.Connection | None = None
    pending_keys: set[str] = field(default_factory=set)
    _cache: dict[str, bool] = field(default_factory=dict, repr=False)

    def customer_exists(self, customer_id: str) -> bool:
        if not customer_id:
            return False
        if customer_id in self._cache:
            return self._cache[customer_id]
        exists = customer_id in self.pending_keys
        if not exists and self.conn is not None:
            row = self.conn.execute(
                "SELECT 1 FROM customers WHERE customer_id = ?", (customer_id,)
            ).fetchone()
            exists = row is not None
        self._cache[customer_id] = exists
        return exists

    def remember(self, customer_id: str) -> None:
        if customer_id:
            self.pending_keys.add(customer_id)
            self._cache[customer_id] = True


def _require_key(record: dict, field_name: str) -> list[Issue]:
    if not record.get(field_name):
        return [Issue("E_MISSING_KEY", field_name, f"{field_name} is required")]
    return []


def _check_email(record: dict, _ctx: ValidationContext) -> list[Issue]:
    email = record.get("email") or ""
    if not email:
        return [Issue("E_BAD_EMAIL", "email", "email is empty")]
    if not EMAIL_RE.match(email):
        return [Issue("E_BAD_EMAIL", "email", f"malformed email {email!r}")]
    return []


def _check_name(record: dict, _ctx: ValidationContext) -> list[Issue]:
    if not record.get("full_name"):
        return [Issue("E_MISSING_NAME", "full_name", "full_name is required")]
    return []


def _check_country(record: dict, _ctx: ValidationContext) -> list[Issue]:
    country = record.get("country")
    if not country:
        return [Issue("E_UNKNOWN_COUNTRY", "country", "country could not be mapped to ISO-3166")]
    if len(country) != 2 or not country.isalpha():
        return [Issue("E_UNKNOWN_COUNTRY", "country", f"invalid country code {country!r}")]
    return []


def _check_segment(record: dict, _ctx: ValidationContext) -> list[Issue]:
    segment = record.get("segment")
    if segment is not None and segment not in SEGMENTS:
        return [Issue("W_UNKNOWN_SEGMENT", "segment", f"unmapped segment {segment!r}", WARNING)]
    return []


def _check_customer_timestamps(record: dict, _ctx: ValidationContext) -> list[Issue]:
    issues: list[Issue] = []
    for field_name in ("source_created_at", "source_updated_at"):
        if not record.get(field_name):
            issues.append(Issue("E_BAD_TIMESTAMP", field_name, f"{field_name} is not a valid timestamp"))
    created, updated = record.get("source_created_at"), record.get("source_updated_at")
    if created and updated and created > updated:
        issues.append(
            Issue("E_TIMESTAMP_ORDER", "created_at", "created_at is after updated_at")
        )
    return issues


def _check_customer_key(record: dict, _ctx: ValidationContext) -> list[Issue]:
    return _require_key(record, "customer_id")


def _check_order_key(record: dict, _ctx: ValidationContext) -> list[Issue]:
    return _require_key(record, "order_id")


def _check_customer_ref(record: dict, _ctx: ValidationContext) -> list[Issue]:
    if not record.get("customer_id"):
        return [Issue("E_MISSING_REF", "customer_id", "customer_id is required")]
    if not _ctx.customer_exists(record["customer_id"]):
        return [
            Issue(
                "E_ORPHAN_CUSTOMER",
                "customer_id",
                f"customer {record['customer_id']!r} does not exist in the warehouse",
            )
        ]
    return []


def _check_amount(record: dict, _ctx: ValidationContext) -> list[Issue]:
    amount = record.get("amount_minor")
    if amount is None:
        return [Issue("E_BAD_AMOUNT", "amount", "amount could not be parsed")]
    if amount <= 0:
        return [Issue("E_BAD_AMOUNT", "amount", f"amount must be positive, got {amount} minor units")]
    return []


def _check_currency(record: dict, _ctx: ValidationContext) -> list[Issue]:
    currency = record.get("currency")
    if not currency:
        return [Issue("E_UNSUPPORTED_CURRENCY", "currency", "currency is empty or unrecognised")]
    if currency not in SUPPORTED_CURRENCIES:
        return [Issue("E_UNSUPPORTED_CURRENCY", "currency", f"currency {currency} is not enabled")]
    return []


def _check_status(record: dict, _ctx: ValidationContext) -> list[Issue]:
    status = record.get("status")
    if status not in ORDER_STATUSES:
        return [Issue("E_BAD_STATUS", "status", f"unknown order status {status!r}")]
    return []


def _check_order_timestamps(record: dict, _ctx: ValidationContext) -> list[Issue]:
    issues: list[Issue] = []
    for field_name in ("ordered_at", "source_updated_at"):
        if not record.get(field_name):
            issues.append(Issue("E_BAD_TIMESTAMP", field_name, f"{field_name} is not a valid timestamp"))
    ordered, updated = record.get("ordered_at"), record.get("source_updated_at")
    if ordered and updated and ordered > updated:
        issues.append(Issue("E_TIMESTAMP_ORDER", "ordered_at", "ordered_at is after updated_at"))
    return issues


Rule = Callable[[dict, ValidationContext], list[Issue]]

CUSTOMER_RULES: tuple[Rule, ...] = (
    _check_customer_key,
    _check_email,
    _check_name,
    _check_country,
    _check_segment,
    _check_customer_timestamps,
)

ORDER_RULES: tuple[Rule, ...] = (
    _check_order_key,
    _check_customer_ref,
    _check_amount,
    _check_currency,
    _check_status,
    _check_order_timestamps,
)

RULES: dict[str, tuple[Rule, ...]] = {
    "customers": CUSTOMER_RULES,
    "orders": ORDER_RULES,
}


def validate(entity: str, record: dict, ctx: ValidationContext) -> list[Issue]:
    return [issue for rule in RULES[entity] for issue in rule(record, ctx)]


def merge_issues(*groups: Iterable[Issue]) -> list[Issue]:
    """Combine issue lists, keeping one instance per (code, field, message)."""
    seen: set[tuple[str, str, str]] = set()
    merged: list[Issue] = []
    for group in groups:
        for issue in group:
            signature = (issue.code, issue.field, issue.message)
            if signature in seen:
                continue
            seen.add(signature)
            merged.append(issue)
    return merged


def has_errors(issues: Iterable[Issue]) -> bool:
    return any(issue.severity == ERROR for issue in issues)

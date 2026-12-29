"""Deterministic synthetic sources.

The generator is seeded and clock-free: the same seed always produces byte-identical
CSV files, and every timestamp is derived from a fixed base date rather than
``datetime.now()``. That is what makes the test suite and the demos reproducible.

Each version of the feed is a *complete* snapshot in the same order a real feed would
deliver it - sorted by ``(updated_at, natural key)`` - so version 2 can be loaded
incrementally on top of version 1.

Injected defects (all deliberate, all documented in docs/patterns.md):

===========  =========================  ==================================
Record       Defect                     Expected outcome
===========  =========================  ==================================
C0006        empty email                quarantine E_BAD_EMAIL
C0010        ``not-an-email``           quarantine E_BAD_EMAIL
C0015        country ``Atlantis``       quarantine E_UNKNOWN_COUNTRY
C0021        ``updated_at`` unparseable quarantine E_BAD_TIMESTAMP
C0004 (dup)  older duplicate row        collapsed by dedupe / stale guard
O0008        currency ``XYZ``           quarantine E_UNSUPPORTED_CURRENCY
O0012        customer ``C9999``         quarantine E_ORPHAN_CUSTOMER (repairable in v2)
O0019        amount ``-15.00``          quarantine E_BAD_AMOUNT
O0023        amount ``abc``             quarantine E_BAD_AMOUNT
O0031        status ``teleported``      quarantine E_BAD_STATUS
O0036        ordered_at > updated_at    quarantine E_TIMESTAMP_ORDER
O0003 (dup)  older duplicate row        collapsed by dedupe / stale guard
===========  =========================  ==================================
"""

from __future__ import annotations

import csv
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .entities import CUSTOMERS, ORDERS, EntitySpec
from .timeutil import format_ts, parse_ts

BASE = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)

FIRST_NAMES = (
    "Ada", "Grace", "Alan", "Edsger", "Barbara", "Donald", "Margaret", "Ken",
    "Linus", "Katherine", "Tim", "Radia", "Vint", "Anita", "Frances", "Dennis",
)
LAST_NAMES = (
    "Lovelace", "Hopper", "Turing", "Dijkstra", "Liskov", "Knuth", "Hamilton",
    "Thompson", "Torvalds", "Johnson", "Berners-Lee", "Perlman", "Cerf", "Borg",
    "Allen", "Ritchie",
)
DOMAINS = ("example.com", "example.org", "mail.example.net", "acme.example")

COUNTRIES = (
    "US", "us", "USA", "United States", "GB", "uk", "United Kingdom", "DE",
    "Germany", "de", "FR", "France", "CA", "Canada", "JP", "Japan", "IN", "India",
    "BR", "Brazil", "MX", "Mexico", "AU", "Australia", "NL", "Netherlands", "ES",
    "Spain", "SE", "Sweden", "SG", "Singapore", "IE", "Ireland", "PL", "Poland",
    "ZA", "South Africa", "KR", "South Korea", "CN", "China", "NZ", "New Zealand",
    "IT", "Italy", "CH", "Switzerland",
)
SEGMENTS = ("enterprise", "midmarket", "smb", "Enterprise", "SMB", "")
CURRENCIES = ("USD", "usd", "$", "US Dollar", "EUR", "eur", "€", "GBP", "£",
              "JPY", "¥", "CAD", "AUD", "CHF", "SEK", "INR", "BRL")
STATUSES = ("paid", "PAID", "shipped", "delivered", "cancelled", "refunded",
            "pending", "Paid", "Shipped")

# Customer ids deliberately excluded from the order pool: their own customer record
# is rejected, so referencing them would create an unrelated orphan cascade.
DEFECT_CUSTOMER_IDS = {"C0006", "C0010", "C0015", "C0021"}
MISSING_CUSTOMER_ID = "C9999"


@dataclass
class Dataset:
    customers: list[dict[str, str]] = field(default_factory=list)
    orders: list[dict[str, str]] = field(default_factory=list)

    def copy(self) -> "Dataset":
        return Dataset([dict(row) for row in self.customers], [dict(row) for row in self.orders])


def ts(minutes: int = 0) -> str:
    return format_ts(BASE + timedelta(minutes=minutes))


def customer_id(index: int) -> str:
    return f"C{index:04d}"


def order_id(index: int) -> str:
    return f"O{index:05d}"


def _amount(rng: random.Random, value: float) -> str:
    style = rng.randrange(5)
    if style == 0:
        return f"{value:.2f}"
    if style == 1:
        return f"{value:,.2f}"
    if style == 2:
        return f"${value:.2f}"
    if style == 3:
        return f"{int(value)}" if value == int(value) else f"{value:.2f}"
    return f" {value:.2f} "


#: The built-in defects name specific rows, so a feed cannot be smaller than this.
MIN_CUSTOMERS = 40
MIN_ORDERS = 36


def build(seed: int = 42, n_customers: int = 120, n_orders: int = 300) -> Dataset:
    """Version 1: a first full extract with the defects listed in the module docstring."""
    if n_customers < MIN_CUSTOMERS or n_orders < MIN_ORDERS:
        raise ValueError(
            f"a feed needs at least {MIN_CUSTOMERS} customers and {MIN_ORDERS} orders"
        )
    rng = random.Random(seed)
    dataset = Dataset()

    for index in range(1, n_customers + 1):
        first = FIRST_NAMES[index % len(FIRST_NAMES)]
        last = LAST_NAMES[(index * 7) % len(LAST_NAMES)]
        dataset.customers.append(
            {
                "customer_id": customer_id(index),
                "email": f"{first}.{last}.{index}@{rng.choice(DOMAINS)}".lower(),
                "full_name": f"{first} {last}",
                "country": rng.choice(COUNTRIES),
                "segment": rng.choice(SEGMENTS),
                "is_deleted": "0",
                "created_at": ts(index * 3),
                "updated_at": ts(index * 3),
            }
        )

    pool = [row["customer_id"] for row in dataset.customers if row["customer_id"] not in DEFECT_CUSTOMER_IDS]
    for index in range(1, n_orders + 1):
        value = round(rng.uniform(5, 2500), 2)
        ordered = index * 2
        dataset.orders.append(
            {
                "order_id": order_id(index),
                "customer_id": rng.choice(pool),
                "amount": _amount(rng, value),
                "currency": rng.choice(CURRENCIES),
                "status": rng.choice(STATUSES),
                "ordered_at": ts(ordered),
                "updated_at": ts(ordered + 5),
            }
        )

    _inject_defects(dataset, rng)
    return dataset


def _inject_defects(dataset: Dataset, rng: random.Random) -> None:
    customers = {row["customer_id"]: row for row in dataset.customers}
    customers["C0006"]["email"] = ""
    customers["C0010"]["email"] = "not-an-email"
    customers["C0015"]["country"] = "Atlantis"
    customers["C0021"]["updated_at"] = "not-a-date"

    # A stale duplicate: the same customer delivered twice, the second copy older.
    stale_customer = dict(customers["C0004"])
    stale_customer["segment"] = "smb"
    stale_customer["updated_at"] = ts(1)
    dataset.customers.append(stale_customer)

    orders = {row["order_id"]: row for row in dataset.orders}
    orders["O00008"]["currency"] = "XYZ"
    orders["O00012"]["customer_id"] = MISSING_CUSTOMER_ID
    orders["O00019"]["amount"] = "-15.00"
    orders["O00023"]["amount"] = "abc"
    orders["O00031"]["status"] = "teleported"
    orders["O00036"]["ordered_at"] = ts(10_000)
    orders["O00036"]["updated_at"] = ts(9_000)

    stale_order = dict(orders["O00003"])
    stale_order["status"] = "pending"
    stale_order["updated_at"] = ts(2)
    dataset.orders.append(stale_order)


def apply_version_2(dataset: Dataset, seed: int = 42, n_customers: int = 120) -> Dataset:
    """Version 2: updates, soft deletes, new rows and the repair for the orphan order."""
    rng = random.Random(seed + 1)
    updated = dataset.copy()
    by_id = {row["customer_id"]: row for row in updated.customers}

    for index in range(26, 36):
        row = by_id[customer_id(index)]
        row["segment"] = "enterprise" if index % 2 else "midmarket"
        row["updated_at"] = ts(60 * 24 * 40 + index)  # day 40 of the timeline

    for index in range(36, 41):
        row = by_id[customer_id(index)]
        row["is_deleted"] = "1"
        row["updated_at"] = ts(60 * 24 * 41 + index)

    for index in range(n_customers + 1, n_customers + 21):
        first = FIRST_NAMES[index % len(FIRST_NAMES)]
        last = LAST_NAMES[(index * 5) % len(LAST_NAMES)]
        updated.customers.append(
            {
                "customer_id": customer_id(index),
                "email": f"{first}.{last}.{index}@{rng.choice(DOMAINS)}".lower(),
                "full_name": f"{first} {last}",
                "country": rng.choice(COUNTRIES),
                "segment": rng.choice(SEGMENTS),
                "is_deleted": "0",
                "created_at": ts(60 * 24 * 40 + index),
                "updated_at": ts(60 * 24 * 42 + index),
            }
        )

    # The missing customer arrives: the quarantined orphan order becomes loadable.
    updated.customers.append(
        {
            "customer_id": MISSING_CUSTOMER_ID,
            "email": "late.arrival@example.com",
            "full_name": "Late Arrival",
            "country": "United Kingdom",
            "segment": "enterprise",
            "is_deleted": "0",
            "created_at": ts(60 * 24 * 41),
            "updated_at": ts(60 * 24 * 43),
        }
    )

    orders_by_id = {row["order_id"]: row for row in updated.orders}
    for index in range(1, 16):
        row = orders_by_id[order_id(index)]
        row["status"] = "shipped"
        row["updated_at"] = ts(60 * 24 * 40 + index)

    for index in range(301, 316):
        value = round(rng.uniform(5, 2500), 2)
        updated.orders.append(
            {
                "order_id": order_id(index),
                "customer_id": rng.choice([customer_id(i) for i in range(50, 70)]),
                "amount": _amount(rng, value),
                "currency": rng.choice(CURRENCIES),
                "status": rng.choice(STATUSES),
                "ordered_at": ts(60 * 24 * 40 + index),
                "updated_at": ts(60 * 24 * 42 + index),
            }
        )

    # Two new defects so incremental runs also exercise quarantine.
    for row in updated.orders:
        if row["order_id"] == order_id(301):
            row["currency"] = "XYZ"
        elif row["order_id"] == order_id(302):
            row["customer_id"] = "C8888"
    return updated


def _sort_key(spec: EntitySpec):
    def key(row: dict[str, str]) -> tuple[str, str]:
        return (parse_ts(row.get(spec.watermark_field)) or "", row.get(spec.natural_key, ""))

    return key


def write_sources(dataset: Dataset, out_dir: Path | str) -> dict[str, int]:
    """Write both feeds as CSV, ordered by ``(updated_at, natural key)``."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for spec, rows in ((CUSTOMERS, dataset.customers), (ORDERS, dataset.orders)):
        ordered = sorted(rows, key=_sort_key(spec))
        path = out / spec.source_file
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(spec.columns))
            writer.writeheader()
            for row in ordered:
                writer.writerow({column: row.get(column, "") for column in spec.columns})
        counts[spec.name] = len(ordered)
    return counts


def generate(
    out_dir: Path | str,
    seed: int = 42,
    n_customers: int = 120,
    n_orders: int = 300,
    version: int = 1,
) -> dict[str, int]:
    dataset = build(seed=seed, n_customers=n_customers, n_orders=n_orders)
    if version >= 2:
        dataset = apply_version_2(dataset, seed=seed, n_customers=n_customers)
    return write_sources(dataset, out_dir)

"""Transformation: turn messy source strings into typed, canonical values.

Normalisation is deliberately *lenient*: it records an :class:`Issue` when a value
cannot be interpreted instead of raising, because a single bad cell must not abort
a batch of thousands. Business rules live in :mod:`dip.validate`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from .models import ERROR, Issue, RawRow
from .timeutil import parse_ts

_WS = re.compile(r"\s+")

COUNTRY_ALIASES = {
    "us": "US", "usa": "US", "united states": "US", "united states of america": "US",
    "u.s.": "US", "u.s.a.": "US",
    "gb": "GB", "uk": "GB", "gbr": "GB", "united kingdom": "GB", "great britain": "GB",
    "de": "DE", "deu": "DE", "germany": "DE", "deutschland": "DE",
    "fr": "FR", "fra": "FR", "france": "FR",
    "ca": "CA", "can": "CA", "canada": "CA",
    "au": "AU", "aus": "AU", "australia": "AU",
    "jp": "JP", "jpn": "JP", "japan": "JP",
    "in": "IN", "ind": "IN", "india": "IN",
    "br": "BR", "bra": "BR", "brazil": "BR", "brasil": "BR",
    "mx": "MX", "mex": "MX", "mexico": "MX",
    "nl": "NL", "nld": "NL", "netherlands": "NL", "the netherlands": "NL",
    "es": "ES", "esp": "ES", "spain": "ES",
    "it": "IT", "ita": "IT", "italy": "IT",
    "se": "SE", "swe": "SE", "sweden": "SE",
    "ch": "CH", "che": "CH", "switzerland": "CH",
    "sg": "SG", "sgp": "SG", "singapore": "SG",
    "nz": "NZ", "nzl": "NZ", "new zealand": "NZ",
    "ie": "IE", "irl": "IE", "ireland": "IE",
    "pl": "PL", "pol": "PL", "poland": "PL",
    "za": "ZA", "zaf": "ZA", "south africa": "ZA",
    "kr": "KR", "kor": "KR", "south korea": "KR",
    "cn": "CN", "chn": "CN", "china": "CN",
}

CURRENCY_ALIASES = {
    "usd": "USD", "$": "USD", "us$": "USD", "us dollar": "USD", "dollar": "USD",
    "eur": "EUR", "€": "EUR", "euro": "EUR",
    "gbp": "GBP", "£": "GBP", "pound": "GBP", "pound sterling": "GBP",
    "jpy": "JPY", "¥": "JPY", "yen": "JPY",
    "cad": "CAD", "c$": "CAD", "canadian dollar": "CAD",
    "aud": "AUD", "a$": "AUD", "australian dollar": "AUD",
    "chf": "CHF", "swiss franc": "CHF",
    "sek": "SEK", "inr": "INR", "₹": "INR", "brl": "BRL", "r$": "BRL",
}

# ISO 4217 minor-unit exponents that differ from the default of two.
CURRENCY_SCALE = {"JPY": 0, "KRW": 0, "VND": 0, "CLP": 0, "ISK": 0,
                  "BHD": 3, "KWD": 3, "OMR": 3, "JOD": 3, "TND": 3}

TRUE_VALUES = {"1", "true", "t", "yes", "y"}
FALSE_VALUES = {"0", "false", "f", "no", "n", ""}

SEGMENTS = {"enterprise", "midmarket", "smb"}

_MONEY_NOISE = re.compile(r"[^0-9.\-]")


@dataclass
class TransformResult:
    record: dict[str, Any] = field(default_factory=dict)
    issues: list[Issue] = field(default_factory=list)

    @property
    def has_errors(self) -> bool:
        return any(issue.severity == ERROR for issue in self.issues)


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    return _WS.sub(" ", str(value)).strip()


def normalise_email(value: Any) -> str:
    return clean_text(value).lower()


def normalise_country(value: Any) -> str | None:
    """Return an ISO-3166 alpha-2 code, or ``None`` when the value is unrecognised."""
    text = clean_text(value).lower().rstrip(".")
    if not text:
        return None
    if text in COUNTRY_ALIASES:
        return COUNTRY_ALIASES[text]
    upper = text.upper()
    if len(upper) == 2 and upper.isalpha():
        return upper  # unknown but structurally valid alpha-2; validate decides
    return None


def normalise_currency(value: Any) -> str | None:
    text = clean_text(value).lower()
    if not text:
        return None
    if text in CURRENCY_ALIASES:
        return CURRENCY_ALIASES[text]
    upper = text.upper()
    return upper if len(upper) == 3 and upper.isalpha() else None


def parse_bool(value: Any) -> bool | None:
    text = clean_text(value).lower()
    if text in TRUE_VALUES:
        return True
    if text in FALSE_VALUES:
        return False
    return None


def parse_amount_minor(value: Any, currency: str | None) -> int | None:
    """Parse a money cell into integer minor units.

    Accepts ``1299``, ``1,299.00``, ``$45.10``, ``(45.10)`` (accounting negative) and
    ``-12``. Integer minor units avoid binary floating-point drift in the warehouse.
    """
    text = clean_text(value)
    if not text:
        return None
    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1]
    text = text.replace(" ", "")
    text = _MONEY_NOISE.sub("", text)
    if text in ("", "-", ".", "-.") or text.count(".") > 1:
        return None
    try:
        amount = Decimal(text)
    except InvalidOperation:
        return None
    if negative:
        amount = -amount
    scale = CURRENCY_SCALE.get((currency or "USD").upper(), 2)
    quantised = amount.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
    return int(quantised.scaleb(scale))


def normalise_customer(raw: RawRow) -> TransformResult:
    result = TransformResult()
    payload = raw.payload

    customer_id = clean_text(payload.get("customer_id"))
    if not customer_id:
        result.issues.append(Issue("E_MISSING_KEY", "customer_id", "customer_id is empty"))

    created_at = parse_ts(payload.get("created_at"))
    if created_at is None:
        result.issues.append(
            Issue("E_BAD_TIMESTAMP", "created_at", f"unparseable created_at {payload.get('created_at')!r}")
        )

    updated_at = parse_ts(payload.get("updated_at"))
    if updated_at is None:
        result.issues.append(
            Issue("E_BAD_TIMESTAMP", "updated_at", f"unparseable updated_at {payload.get('updated_at')!r}")
        )

    segment = clean_text(payload.get("segment")).lower()

    result.record = {
        "_key": customer_id,
        "customer_id": customer_id,
        "email": normalise_email(payload.get("email")),
        "full_name": clean_text(payload.get("full_name")),
        "country": normalise_country(payload.get("country")),
        "segment": segment or None,
        "is_deleted": 1 if parse_bool(payload.get("is_deleted")) else 0,
        "source_created_at": created_at,
        "source_updated_at": updated_at,
    }
    return result


def normalise_order(raw: RawRow) -> TransformResult:
    result = TransformResult()
    payload = raw.payload

    order_id = clean_text(payload.get("order_id"))
    if not order_id:
        result.issues.append(Issue("E_MISSING_KEY", "order_id", "order_id is empty"))

    customer_id = clean_text(payload.get("customer_id"))
    if not customer_id:
        result.issues.append(Issue("E_MISSING_REF", "customer_id", "customer_id is empty"))

    currency = normalise_currency(payload.get("currency"))
    if currency is None:
        result.issues.append(
            Issue("E_UNSUPPORTED_CURRENCY", "currency", f"unrecognised currency {payload.get('currency')!r}")
        )

    amount_minor = parse_amount_minor(payload.get("amount"), currency)
    if amount_minor is None:
        result.issues.append(
            Issue("E_BAD_AMOUNT", "amount", f"unparseable amount {payload.get('amount')!r}")
        )

    ordered_at = parse_ts(payload.get("ordered_at"))
    if ordered_at is None:
        result.issues.append(
            Issue("E_BAD_TIMESTAMP", "ordered_at", f"unparseable ordered_at {payload.get('ordered_at')!r}")
        )

    updated_at = parse_ts(payload.get("updated_at"))
    if updated_at is None:
        result.issues.append(
            Issue("E_BAD_TIMESTAMP", "updated_at", f"unparseable updated_at {payload.get('updated_at')!r}")
        )

    status = clean_text(payload.get("status")).lower()
    result.record = {
        "_key": order_id,
        "order_id": order_id,
        "customer_id": customer_id,
        "amount_minor": amount_minor,
        "currency": currency,
        "status": status,
        "ordered_at": ordered_at,
        "source_updated_at": updated_at,
    }
    return result


TRANSFORMERS = {
    "customers": normalise_customer,
    "orders": normalise_order,
}


def dedupe_latest(
    rows: list[RawRow], key_field: str, ts_field: str
) -> tuple[list[RawRow], int]:
    """Collapse repeated natural keys, keeping the most recent version.

    Ties on ``ts_field`` break on the higher source row number, so the winner is a
    function of the data alone and not of dictionary or file-system ordering.
    """
    winners: dict[str, tuple[tuple[str, int], RawRow]] = {}
    for row in rows:
        key = row.natural_key(key_field)
        rank = (parse_ts(row.payload.get(ts_field)) or "", row.source_row)
        current = winners.get(key)
        if current is None or rank > current[0]:
            winners[key] = (rank, row)
    kept = [entry[1] for entry in winners.values()]
    kept.sort(key=lambda r: r.source_row)
    return kept, len(rows) - len(kept)

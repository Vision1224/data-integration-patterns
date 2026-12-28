"""Loading: idempotent upserts, stale-write rejection and change detection.

Three independent guards make a repeated or replayed batch harmless:

1. ``ON CONFLICT (natural_key) DO UPDATE`` - the key exists once, by constraint.
2. A guard predicate on the update - an older version of a row can never overwrite
   a newer one, so out-of-order replay cannot regress data.
3. Change detection on ``content_hash`` - an identical replay performs no write at
   all, which keeps ``row_version`` a meaningful change counter.

Every value is bound as a parameter. No SQL in this module is built from data.
"""

from __future__ import annotations

import sqlite3

from .models import LoadStats, StagedRecord, content_hash
from .timeutil import parse_ts, utcnow_iso

CUSTOMER_UPSERT = """
INSERT INTO customers (
    customer_id, email, full_name, country, segment, is_deleted, source_created_at,
    source_updated_at, content_hash, row_version, first_seen_run, last_seen_run,
    last_batch_id, loaded_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
ON CONFLICT (customer_id) DO UPDATE SET
    email             = excluded.email,
    full_name         = excluded.full_name,
    country           = excluded.country,
    segment           = excluded.segment,
    is_deleted        = excluded.is_deleted,
    source_created_at = excluded.source_created_at,
    source_updated_at = excluded.source_updated_at,
    content_hash      = excluded.content_hash,
    row_version       = customers.row_version + 1,
    last_seen_run     = excluded.last_seen_run,
    last_batch_id     = excluded.last_batch_id,
    loaded_at         = excluded.loaded_at
WHERE excluded.content_hash <> customers.content_hash
  AND julianday(excluded.source_updated_at) >= julianday(customers.source_updated_at)
"""

ORDER_UPSERT = """
INSERT INTO orders (
    order_id, customer_id, amount_minor, currency, status, ordered_at,
    source_updated_at, content_hash, row_version, first_seen_run, last_seen_run,
    last_batch_id, loaded_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
ON CONFLICT (order_id) DO UPDATE SET
    customer_id       = excluded.customer_id,
    amount_minor      = excluded.amount_minor,
    currency          = excluded.currency,
    status            = excluded.status,
    ordered_at        = excluded.ordered_at,
    source_updated_at = excluded.source_updated_at,
    content_hash      = excluded.content_hash,
    row_version       = orders.row_version + 1,
    last_seen_run     = excluded.last_seen_run,
    last_batch_id     = excluded.last_batch_id,
    loaded_at         = excluded.loaded_at
WHERE excluded.content_hash <> orders.content_hash
  AND julianday(excluded.source_updated_at) >= julianday(orders.source_updated_at)
"""

STATE_LOOKUP = {
    "customers": "SELECT source_updated_at, content_hash FROM customers WHERE customer_id = ?",
    "orders": "SELECT source_updated_at, content_hash FROM orders WHERE order_id = ?",
}

UPSERTS = {"customers": CUSTOMER_UPSERT, "orders": ORDER_UPSERT}


def _older(candidate: object, current: object) -> bool:
    """True when *candidate* is chronologically older than *current*.

    Compared as instants rather than strings so a row written before timestamps kept
    fractional seconds cannot make a genuinely newer update look stale.
    """
    left = parse_ts(candidate) or ("" if candidate is None else str(candidate))
    right = parse_ts(current) or ("" if current is None else str(current))
    return left < right


def classify(
    conn: sqlite3.Connection, entity: str, key: str, record_hash: str, updated_at: str
) -> str:
    """Decide what to do with a row before touching it.

    Reading the current state first is what lets the loader report *why* nothing was
    written. The upsert guard below repeats the same predicate as a safety net.
    """
    existing = conn.execute(STATE_LOOKUP[entity], (key,)).fetchone()
    if existing is None:
        return "insert"
    if existing["content_hash"] == record_hash:
        return "unchanged"
    if _older(updated_at, existing["source_updated_at"]):
        return "stale"
    return "update"


def record_hash(record: dict) -> str:
    return content_hash({k: v for k, v in record.items() if not k.startswith("_")})


def load_records(
    conn: sqlite3.Connection,
    entity: str,
    records: list[StagedRecord],
    run_id: str,
    batch_id: str,
    stats: LoadStats,
    now: str | None = None,
) -> None:
    now = now or utcnow_iso()
    sql = UPSERTS[entity]

    for staged in records:
        record = staged.record
        key = str(record["_key"])
        digest = record_hash(record)
        decision = classify(conn, entity, key, digest, record["source_updated_at"])

        if decision == "unchanged":
            stats.unchanged += 1
            continue
        if decision == "stale":
            stats.stale += 1
            continue

        if entity == "customers":
            params = (
                record["customer_id"],
                record["email"],
                record["full_name"],
                record["country"],
                record["segment"],
                record["is_deleted"],
                record["source_created_at"],
                record["source_updated_at"],
                digest,
                run_id,
                run_id,
                batch_id,
                now,
            )
        else:
            params = (
                record["order_id"],
                record["customer_id"],
                record["amount_minor"],
                record["currency"],
                record["status"],
                record["ordered_at"],
                record["source_updated_at"],
                digest,
                run_id,
                run_id,
                batch_id,
                now,
            )

        cursor = conn.execute(sql, params)
        if cursor.rowcount != 1:
            raise RuntimeError(
                f"upsert for {entity}:{key} wrote {cursor.rowcount} rows "
                "(expected 1): the guard predicate disagreed with the classifier"
            )
        if decision == "insert":
            stats.inserted += 1
        else:
            stats.updated += 1


COUNT_SQL = {
    "customers": "SELECT COUNT(*) FROM customers",
    "orders": "SELECT COUNT(*) FROM orders",
}


def load_count(conn: sqlite3.Connection, entity: str) -> int:
    return int(conn.execute(COUNT_SQL[entity]).fetchone()[0])

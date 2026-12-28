"""Database schema.

The schema is split into two planes that share one database file so that every
batch can update both in a single transaction:

* **Control plane** (``etl_*``): runs, locks, checkpoints, the batch ledger,
  the landing zone and the quarantine.
* **Data plane** (``customers``, ``orders``): the curated tables consumers query.

Sharing one file is what makes an atomic checkpoint possible: the data write and
the watermark write commit together or not at all.
"""

from __future__ import annotations

import sqlite3

from .models import content_hash

SCHEMA_VERSION = 3

DDL = """
-- ---------------------------------------------------------------- control plane
CREATE TABLE IF NOT EXISTS etl_schema (
    version    INTEGER NOT NULL,
    applied_at TEXT    NOT NULL
);

-- One row per pipeline execution attempt, including failed and aborted attempts.
CREATE TABLE IF NOT EXISTS etl_run (
    run_id           TEXT PRIMARY KEY,
    pipeline         TEXT NOT NULL,
    mode             TEXT NOT NULL DEFAULT 'incremental',
    status           TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'aborted')),
    started_at       TEXT NOT NULL,
    finished_at      TEXT,
    heartbeat_at     TEXT,
    pid              INTEGER,
    host             TEXT,
    rows_extracted   INTEGER NOT NULL DEFAULT 0,
    rows_loaded      INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    rows_skipped     INTEGER NOT NULL DEFAULT 0,
    batches          INTEGER NOT NULL DEFAULT 0,
    error            TEXT
);
CREATE INDEX IF NOT EXISTS ix_run_pipeline ON etl_run (pipeline, started_at);

-- Mutual exclusion. A lease expires so a killed process cannot wedge the pipeline.
CREATE TABLE IF NOT EXISTS etl_lock (
    pipeline         TEXT PRIMARY KEY,
    run_id           TEXT NOT NULL,
    acquired_at      TEXT NOT NULL,
    lease_expires_at TEXT NOT NULL,
    -- Fencing token: incremented on every takeover. A writer holding an older fence
    -- can no longer renew, write or finalise anything.
    fence            INTEGER NOT NULL DEFAULT 0
);

-- High-water mark per (pipeline, entity). Advanced inside the batch transaction.
CREATE TABLE IF NOT EXISTS etl_checkpoint (
    pipeline       TEXT NOT NULL,
    entity         TEXT NOT NULL,
    watermark_ts   TEXT NOT NULL DEFAULT '',
    watermark_key  TEXT NOT NULL DEFAULT '',
    rows_committed INTEGER NOT NULL DEFAULT 0,
    batches        INTEGER NOT NULL DEFAULT 0,
    updated_at     TEXT NOT NULL,
    run_id         TEXT NOT NULL,
    version        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (pipeline, entity)
);

-- Idempotency ledger: a batch_id is applied at most once, ever.
CREATE TABLE IF NOT EXISTS etl_batch (
    batch_id      TEXT PRIMARY KEY,
    pipeline      TEXT NOT NULL,
    entity        TEXT NOT NULL,
    kind          TEXT NOT NULL DEFAULT 'stream',
    seq           INTEGER NOT NULL,
    run_id        TEXT NOT NULL,
    first_key     TEXT,
    last_key      TEXT,
    watermark_ts  TEXT,
    watermark_key TEXT,
    row_count     INTEGER NOT NULL,
    loaded        INTEGER NOT NULL,
    quarantined   INTEGER NOT NULL,
    skipped       INTEGER NOT NULL,
    checksum      TEXT NOT NULL,
    committed_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_batch_run ON etl_batch (run_id, entity, seq);
CREATE INDEX IF NOT EXISTS ix_batch_entity ON etl_batch (entity, committed_at);

-- Landing zone: every extracted row verbatim, accepted or rejected.
CREATE TABLE IF NOT EXISTS etl_landing (
    landing_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id     TEXT NOT NULL REFERENCES etl_batch (batch_id),
    entity       TEXT NOT NULL,
    source_file  TEXT NOT NULL,
    source_row   INTEGER NOT NULL,
    natural_key  TEXT,
    content_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    ingested_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_landing_batch ON etl_landing (batch_id, source_row);

-- Rejected records, deduplicated by content so repeated extraction cannot bloat it.
CREATE TABLE IF NOT EXISTS etl_quarantine (
    quarantine_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline        TEXT NOT NULL,
    entity          TEXT NOT NULL,
    batch_id        TEXT NOT NULL,
    run_id          TEXT NOT NULL,
    source_file     TEXT,
    source_row      INTEGER,
    natural_key     TEXT,
    error_codes     TEXT NOT NULL,
    messages_json   TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'open'
                    CHECK (status IN ('open', 'replayed', 'discarded')),
    attempts        INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    last_attempt_at TEXT NOT NULL,
    resolved_at     TEXT,
    resolution_run_id TEXT,
    UNIQUE (pipeline, entity, content_hash)
);
CREATE INDEX IF NOT EXISTS ix_quarantine_status ON etl_quarantine (pipeline, entity, status);

-- ------------------------------------------------------------------ data plane
CREATE TABLE IF NOT EXISTS customers (
    customer_id       TEXT PRIMARY KEY,
    email             TEXT NOT NULL,
    full_name         TEXT NOT NULL,
    country           TEXT NOT NULL,
    segment           TEXT,
    is_deleted        INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    source_created_at TEXT NOT NULL,
    source_updated_at TEXT NOT NULL,
    content_hash      TEXT NOT NULL,
    row_version       INTEGER NOT NULL DEFAULT 1,
    first_seen_run    TEXT NOT NULL,
    last_seen_run     TEXT NOT NULL,
    last_batch_id     TEXT NOT NULL,
    loaded_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    order_id          TEXT PRIMARY KEY,
    customer_id       TEXT NOT NULL REFERENCES customers (customer_id),
    amount_minor      INTEGER NOT NULL,
    currency          TEXT NOT NULL,
    status            TEXT NOT NULL,
    ordered_at        TEXT NOT NULL,
    source_updated_at TEXT NOT NULL,
    content_hash      TEXT NOT NULL,
    row_version       INTEGER NOT NULL DEFAULT 1,
    first_seen_run    TEXT NOT NULL,
    last_seen_run     TEXT NOT NULL,
    last_batch_id     TEXT NOT NULL,
    loaded_at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_orders_customer ON orders (customer_id);
"""


def init_db(conn: sqlite3.Connection) -> None:
    """Create or upgrade the schema. Idempotent and safe to call on every run."""
    conn.executescript(DDL)
    _upgrade(conn)
    from .timeutil import utcnow_iso

    row = conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()
    if row is None or row[0] is None:
        conn.execute(
            "INSERT INTO etl_schema (version, applied_at) VALUES (?, ?)",
            (SCHEMA_VERSION, utcnow_iso()),
        )
    elif row[0] < SCHEMA_VERSION:
        conn.execute(
            "INSERT INTO etl_schema (version, applied_at) VALUES (?, ?)",
            (SCHEMA_VERSION, utcnow_iso()),
        )


def _upgrade(conn: sqlite3.Connection) -> None:
    """Bring an existing database up to ``SCHEMA_VERSION``.

    ``CREATE TABLE IF NOT EXISTS`` cannot add a column to a table that already exists,
    so additive changes need an explicit step. Each step is guarded, which keeps the
    function safe to call concurrently and on a fresh database.
    """
    lock_columns = {row[1] for row in conn.execute("PRAGMA table_info(etl_lock)")}
    if "fence" not in lock_columns:
        conn.execute("ALTER TABLE etl_lock ADD COLUMN fence INTEGER NOT NULL DEFAULT 0")

    current = conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()[0]
    if current is not None and current < 3:
        _widen_timestamps(conn)


# Version 3 keeps fractional seconds in every canonical timestamp. Values written by an
# older release are the legacy 20-character ``YYYY-MM-DDTHH:MM:SSZ`` form; widening them
# to ``.000000`` makes them comparable with new values by plain string order. The old
# release had already discarded any fraction it saw, so zero is the only faithful value.
_WIDEN_TIMESTAMPS = (
    "UPDATE etl_schema SET applied_at = substr(applied_at, 1, 19) || '.000000Z' "
    "WHERE applied_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_run SET started_at = substr(started_at, 1, 19) || '.000000Z' "
    "WHERE started_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_run SET finished_at = substr(finished_at, 1, 19) || '.000000Z' "
    "WHERE finished_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_run SET heartbeat_at = substr(heartbeat_at, 1, 19) || '.000000Z' "
    "WHERE heartbeat_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_lock SET acquired_at = substr(acquired_at, 1, 19) || '.000000Z' "
    "WHERE acquired_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_lock SET lease_expires_at = substr(lease_expires_at, 1, 19) || '.000000Z' "
    "WHERE lease_expires_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_checkpoint SET watermark_ts = substr(watermark_ts, 1, 19) || '.000000Z' "
    "WHERE watermark_ts LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_checkpoint SET updated_at = substr(updated_at, 1, 19) || '.000000Z' "
    "WHERE updated_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_batch SET watermark_ts = substr(watermark_ts, 1, 19) || '.000000Z' "
    "WHERE watermark_ts LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_batch SET committed_at = substr(committed_at, 1, 19) || '.000000Z' "
    "WHERE committed_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_landing SET ingested_at = substr(ingested_at, 1, 19) || '.000000Z' "
    "WHERE ingested_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_quarantine SET created_at = substr(created_at, 1, 19) || '.000000Z' "
    "WHERE created_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_quarantine SET last_attempt_at = substr(last_attempt_at, 1, 19) || '.000000Z' "
    "WHERE last_attempt_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE etl_quarantine SET resolved_at = substr(resolved_at, 1, 19) || '.000000Z' "
    "WHERE resolved_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE customers SET source_created_at = substr(source_created_at, 1, 19) || '.000000Z' "
    "WHERE source_created_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE customers SET source_updated_at = substr(source_updated_at, 1, 19) || '.000000Z' "
    "WHERE source_updated_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE customers SET loaded_at = substr(loaded_at, 1, 19) || '.000000Z' "
    "WHERE loaded_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE orders SET ordered_at = substr(ordered_at, 1, 19) || '.000000Z' "
    "WHERE ordered_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE orders SET source_updated_at = substr(source_updated_at, 1, 19) || '.000000Z' "
    "WHERE source_updated_at LIKE '____-__-__T__:__:__Z'",
    "UPDATE orders SET loaded_at = substr(loaded_at, 1, 19) || '.000000Z' "
    "WHERE loaded_at LIKE '____-__-__T__:__:__Z'",
)

CUSTOMER_HASH_SQL = (
    "SELECT customer_id, email, full_name, country, segment, is_deleted, "
    "source_created_at, source_updated_at FROM customers"
)
CUSTOMER_HASH_UPDATE = "UPDATE customers SET content_hash = ? WHERE customer_id = ?"

ORDER_HASH_SQL = (
    "SELECT order_id, customer_id, amount_minor, currency, status, ordered_at, "
    "source_updated_at FROM orders"
)
ORDER_HASH_UPDATE = "UPDATE orders SET content_hash = ? WHERE order_id = ?"


def _widen_timestamps(conn: sqlite3.Connection) -> None:
    """Widen legacy timestamps, then rebuild the hashes computed from them.

    A curated row's ``content_hash`` covers its canonical timestamps. Widening those
    timestamps without recomputing the hash would make every existing row look changed
    to the loader and mismatched to reconciliation, so the two go together.
    """
    for statement in _WIDEN_TIMESTAMPS:
        conn.execute(statement)

    for row in list(conn.execute(CUSTOMER_HASH_SQL)):
        record = {
            "customer_id": row["customer_id"],
            "email": row["email"],
            "full_name": row["full_name"],
            "country": row["country"],
            "segment": row["segment"],
            "is_deleted": row["is_deleted"],
            "source_created_at": row["source_created_at"],
            "source_updated_at": row["source_updated_at"],
        }
        conn.execute(CUSTOMER_HASH_UPDATE, (content_hash(record), row["customer_id"]))

    for row in list(conn.execute(ORDER_HASH_SQL)):
        record = {
            "order_id": row["order_id"],
            "customer_id": row["customer_id"],
            "amount_minor": row["amount_minor"],
            "currency": row["currency"],
            "status": row["status"],
            "ordered_at": row["ordered_at"],
            "source_updated_at": row["source_updated_at"],
        }
        conn.execute(ORDER_HASH_UPDATE, (content_hash(record), row["order_id"]))

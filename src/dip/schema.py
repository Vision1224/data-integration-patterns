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

SCHEMA_VERSION = 1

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
    lease_expires_at TEXT NOT NULL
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
    """Create the schema if absent. Idempotent and safe to call on every run."""
    conn.executescript(DDL)
    from .timeutil import utcnow_iso

    if conn.execute("SELECT 1 FROM etl_schema").fetchone() is None:
        conn.execute(
            "INSERT INTO etl_schema (version, applied_at) VALUES (?, ?)",
            (SCHEMA_VERSION, utcnow_iso()),
        )

"""Shared fixtures: a throwaway warehouse plus helpers used by most tests."""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from dip import db, schema, synth  # noqa: E402
from dip.pipeline import Pipeline, PipelineConfig  # noqa: E402


class Warehouse:
    """Small harness around one database file and one source directory."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.db_path = root / "warehouse.db"
        self.source_dir = root / "raw"
        self.root.mkdir(parents=True, exist_ok=True)

    def generate(self, version: int = 1, **kwargs) -> dict[str, int]:
        return synth.generate(self.source_dir, version=version, **kwargs)

    def run(self, hooks=None, **kwargs):
        config = PipelineConfig(
            db_path=self.db_path, source_dir=self.source_dir, **kwargs
        )
        with Pipeline(config, hooks=hooks) as pipeline:
            return pipeline.run()

    def connect(self) -> sqlite3.Connection:
        conn = db.connect(self.db_path)
        schema.init_db(conn)
        return conn

    def count(self, sql: str, params: tuple = ()) -> int:
        conn = self.connect()
        try:
            return int(conn.execute(sql, params).fetchone()[0])
        finally:
            conn.close()

    def rows(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        conn = self.connect()
        try:
            return list(conn.execute(sql, params))
        finally:
            conn.close()


def customer_row(customer_id: str, updated_at: str, **overrides) -> dict[str, str]:
    row = {
        "customer_id": customer_id,
        "email": f"{customer_id.lower()}@example.com",
        "full_name": f"Customer {customer_id}",
        "country": "US",
        "segment": "smb",
        "is_deleted": "0",
        "created_at": updated_at,
        "updated_at": updated_at,
    }
    row.update(overrides)
    return row


def order_row(order_id: str, customer_id: str, updated_at: str, **overrides) -> dict[str, str]:
    row = {
        "order_id": order_id,
        "customer_id": customer_id,
        "amount": "10.00",
        "currency": "USD",
        "status": "paid",
        "ordered_at": updated_at,
        "updated_at": updated_at,
    }
    row.update(overrides)
    return row


def write_feed(warehouse: "Warehouse", customers=(), orders=()) -> None:
    dataset = synth.Dataset(
        customers=[dict(row) for row in customers],
        orders=[dict(row) for row in orders],
    )
    synth.write_sources(dataset, warehouse.source_dir)


@pytest.fixture
def warehouse(tmp_path: Path) -> Warehouse:
    return Warehouse(tmp_path)


@pytest.fixture
def loaded(warehouse: Warehouse) -> Warehouse:
    """A warehouse loaded once from feed version 1 with a small batch size."""
    warehouse.generate(version=1)
    warehouse.run(batch_size=25)
    return warehouse

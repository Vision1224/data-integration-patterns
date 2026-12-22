"""Extraction: watermark keyset semantics, poison rows, lookback and batching."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from dip.entities import CUSTOMERS
from dip.extract import Watermark, batch, extract, read_source


def write_customers(directory: Path, rows: list[dict[str, str]]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / CUSTOMERS.source_file
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(CUSTOMERS.columns))
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in CUSTOMERS.columns})
    return path


def customer_row(customer_id: str, updated_at: str) -> dict[str, str]:
    return {
        "customer_id": customer_id,
        "email": f"{customer_id.lower()}@example.com",
        "full_name": f"Customer {customer_id}",
        "country": "US",
        "segment": "smb",
        "is_deleted": "0",
        "created_at": updated_at,
        "updated_at": updated_at,
    }


def test_read_source_numbers_rows_from_the_first_data_line(tmp_path) -> None:
    path = write_customers(tmp_path, [customer_row("C1", "2026-01-05T09:00:00Z")])
    rows = read_source(path, CUSTOMERS)
    assert rows[0].source_row == 2, "the header occupies line 1"
    assert rows[0].payload["customer_id"] == "C1"


def test_read_source_rejects_a_feed_missing_required_columns(tmp_path) -> None:
    path = tmp_path / CUSTOMERS.source_file
    path.write_text("customer_id,email\nC1,a@b.co\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing required columns"):
        read_source(path, CUSTOMERS)


def test_missing_source_file_is_reported_clearly(tmp_path) -> None:
    with pytest.raises(FileNotFoundError):
        extract(CUSTOMERS, tmp_path)


def test_empty_watermark_extracts_everything(tmp_path) -> None:
    write_customers(tmp_path, [customer_row("C1", "2026-01-05T09:00:00Z"),
                               customer_row("C2", "2026-01-05T10:00:00Z")])
    assert extract(CUSTOMERS, tmp_path, Watermark()).extracted == 2


def test_watermark_excludes_committed_rows(tmp_path) -> None:
    write_customers(
        tmp_path,
        [
            customer_row("C1", "2026-01-05T09:00:00Z"),
            customer_row("C2", "2026-01-05T10:00:00Z"),
            customer_row("C3", "2026-01-05T11:00:00Z"),
        ],
    )
    result = extract(CUSTOMERS, tmp_path, Watermark("2026-01-05T10:00:00Z", "C2"))
    assert [row.payload["customer_id"] for row in result.rows] == ["C3"]
    assert result.skipped_below_watermark == 2


def test_timestamp_tie_is_resolved_by_the_natural_key(tmp_path) -> None:
    """Two rows updated in the same second must not be lost or replayed forever."""
    write_customers(
        tmp_path,
        [
            customer_row("C1", "2026-01-05T10:00:00Z"),
            customer_row("C2", "2026-01-05T10:00:00Z"),
            customer_row("C3", "2026-01-05T10:00:00Z"),
        ],
    )
    after_c1 = extract(CUSTOMERS, tmp_path, Watermark("2026-01-05T10:00:00Z", "C1"))
    assert [row.payload["customer_id"] for row in after_c1.rows] == ["C2", "C3"]

    after_c3 = extract(CUSTOMERS, tmp_path, Watermark("2026-01-05T10:00:00Z", "C3"))
    assert after_c3.extracted == 0, "the tie group is fully consumed, not replayed"


def test_rows_are_returned_in_watermark_order(tmp_path) -> None:
    write_customers(
        tmp_path,
        [
            customer_row("C3", "2026-01-05T11:00:00Z"),
            customer_row("C1", "2026-01-05T09:00:00Z"),
            customer_row("C2", "2026-01-05T10:00:00Z"),
        ],
    )
    result = extract(CUSTOMERS, tmp_path)
    assert [row.payload["customer_id"] for row in result.rows] == ["C1", "C2", "C3"]


def test_unparseable_timestamp_rows_are_always_candidates(tmp_path) -> None:
    write_customers(
        tmp_path,
        [customer_row("C1", "2026-01-05T09:00:00Z"), customer_row("C9", "not-a-date")],
    )
    result = extract(CUSTOMERS, tmp_path, Watermark("2026-12-31T00:00:00Z", "Z9"))
    assert [row.payload["customer_id"] for row in result.rows] == ["C9"]


def test_known_bad_payloads_are_skipped_without_reprocessing(tmp_path) -> None:
    write_customers(tmp_path, [customer_row("C1", "2026-01-05T09:00:00Z")])
    bad = read_source(tmp_path / CUSTOMERS.source_file, CUSTOMERS)[0].content_hash
    result = extract(CUSTOMERS, tmp_path, Watermark(), known_bad={bad})
    assert result.extracted == 0
    assert result.skipped_known_bad == 1


def test_lookback_re_reads_a_recent_window(tmp_path) -> None:
    write_customers(
        tmp_path,
        [
            customer_row("C1", "2026-01-05T09:00:00Z"),
            customer_row("C2", "2026-01-09T09:00:00Z"),
        ],
    )
    watermark = Watermark("2026-01-10T00:00:00Z", "C9")
    assert extract(CUSTOMERS, tmp_path, watermark).extracted == 0
    assert extract(CUSTOMERS, tmp_path, watermark, lookback_seconds=86_400).extracted == 1


def test_full_mode_ignores_the_watermark(tmp_path) -> None:
    write_customers(tmp_path, [customer_row("C1", "2026-01-05T09:00:00Z")])
    result = extract(CUSTOMERS, tmp_path, Watermark("2026-12-31T00:00:00Z", "Z9"), full=True)
    assert result.extracted == 1


def test_batching_covers_every_row_once() -> None:
    rows = [customer_row(f"C{i}", "2026-01-05T09:00:00Z") for i in range(7)]
    from dip.models import RawRow

    raws = [RawRow("customers", "f.csv", index, row) for index, row in enumerate(rows)]
    chunks = list(batch(raws, 3))
    assert [len(chunk) for chunk in chunks] == [3, 3, 1]
    assert sum(chunks, []) == raws


def test_batch_rejects_a_non_positive_size() -> None:
    with pytest.raises(ValueError):
        list(batch([], 0))

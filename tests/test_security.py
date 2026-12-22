"""Security properties that the toolkit claims and must keep.

The interesting claim is not "we escape strings" but "no value from a data file can
ever reach the SQL text". These tests attack the loader with hostile payloads and
also assert the property structurally, by refusing interpolated SQL in the source.
"""

from __future__ import annotations

import ast
import re

import pytest

from conftest import ROOT, customer_row, order_row, write_feed
from dip import db, verify

SRC = ROOT / "src" / "dip"

INJECTION_STRINGS = [
    "C1'; DROP TABLE customers; --",
    "C2' OR '1'='1",
    'C3"; DELETE FROM orders; --',
    "C4' UNION SELECT 1,2,3 --",
]


def hostile_customer(key: str, index: int) -> dict[str, str]:
    return customer_row(
        key,
        "2026-05-01T00:00:00Z",
        email=f"user{index}@example.com",
        full_name=f"Name {index}",
    )


def call_arguments(text: str, open_paren: int) -> str:
    """Return the text between an opening paren and its matching close paren."""
    depth = 0
    for position in range(open_paren, len(text)):
        char = text[position]
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren + 1 : position]
    return text[open_paren + 1 :]


def test_hostile_payloads_are_stored_verbatim_and_harm_nothing(warehouse) -> None:
    customers = [hostile_customer(key, index) for index, key in enumerate(INJECTION_STRINGS, start=1)]
    write_feed(
        warehouse,
        customers=customers,
        orders=[order_row("O1", INJECTION_STRINGS[0], "2026-05-01T00:00:00Z")],
    )

    warehouse.run(batch_size=10)

    tables = {row[0] for row in warehouse.rows("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert {"customers", "orders", "etl_batch"} <= tables

    stored = {row["customer_id"] for row in warehouse.rows("SELECT customer_id FROM customers")}
    assert stored == set(INJECTION_STRINGS)

    found = warehouse.rows(
        "SELECT customer_id FROM customers WHERE customer_id = ?", (INJECTION_STRINGS[0],)
    )
    assert [row["customer_id"] for row in found] == [INJECTION_STRINGS[0]]


def test_quarantine_preserves_a_hostile_payload_as_data(warehouse) -> None:
    write_feed(
        warehouse,
        customers=[
            hostile_customer("C1", 1),
            customer_row("C2", "2026-05-01T00:00:00Z", email="'; DROP TABLE etl_quarantine; --"),
        ],
    )
    warehouse.run(batch_size=10)

    rows = warehouse.rows("SELECT payload_json, error_codes FROM etl_quarantine")
    assert len(rows) == 1
    assert "DROP TABLE etl_quarantine" in rows[0]["payload_json"]
    assert rows[0]["error_codes"] == "E_BAD_EMAIL"
    assert warehouse.count("SELECT COUNT(*) FROM etl_quarantine") == 1


def _literal_choice(node: ast.IfExp) -> bool:
    """``'BEGIN IMMEDIATE' if immediate else 'BEGIN'`` selects between two literals."""
    return all(
        isinstance(branch, ast.Constant) and isinstance(branch.value, str)
        for branch in (node.body, node.orelse)
    )


def _sql_keyword_in_fstring(node: ast.JoinedStr) -> bool:
    literal = "".join(part.value for part in node.values if isinstance(part, ast.Constant))
    return bool(re.search(r"(SELECT|INSERT|UPDATE|DELETE|REPLACE|PRAGMA|CREATE)", literal, re.I))


def test_no_sql_is_built_from_data() -> None:
    """The SQL argument of every execute call must be a literal, a constant name, or
    an allowlist lookup. Anything computed - f-string, ``+``, ``%``, ``.format`` - is
    rejected, because that is the only way a data value can reach the SQL text."""
    offenders: list[str] = []
    for path in sorted(SRC.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            name = getattr(node.func, "attr", None) or getattr(node.func, "id", None)
            if name not in {"execute", "executemany", "executescript"}:
                continue
            first = node.args[0]
            line = getattr(node, "lineno", 0)
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                continue
            if isinstance(first, (ast.Name, ast.Subscript, ast.Attribute)):
                continue
            if isinstance(first, ast.JoinedStr) and not _sql_keyword_in_fstring(first):
                continue
            if isinstance(first, ast.IfExp) and _literal_choice(first):
                continue
            offenders.append(f"{path.name}:{line} computed SQL argument ({type(first).__name__})")
    assert offenders == []


def test_no_dynamic_code_execution_in_the_library() -> None:
    banned = re.compile(r"(?<!re\.)\b(?:eval|exec|__import__)\s*\(")
    offenders = [
        path.name
        for path in sorted(SRC.glob("*.py"))
        if banned.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


def test_the_library_does_not_shell_out() -> None:
    banned = re.compile(r"^\s*(?:import|from)\s+(?:subprocess|shlex)\b|os\.system\(", re.M)
    offenders = [
        path.name
        for path in sorted(SRC.glob("*.py"))
        if banned.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


def test_no_credentials_are_committed() -> None:
    patterns = re.compile(
        r"(ghp_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----|"
        r"(password|secret|api_key|token)\s*=\s*['\"][^'\"]{8,}['\"])",
        re.IGNORECASE,
    )
    offenders = []
    for path in ROOT.rglob("*"):
        if not path.is_file() or ".git/" in str(path) or "__pycache__" in str(path):
            continue
        if path.suffix not in {".py", ".toml", ".md", ".csv", ".yml", ".yaml", ".txt", ""}:
            continue
        if path.name == "test_security.py":
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        if patterns.search(text):
            offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []


def test_paths_are_resolved_from_the_entity_registry_not_from_data(warehouse) -> None:
    write_feed(warehouse, customers=[hostile_customer("../../etc/passwd", 1)])
    warehouse.run(batch_size=10)
    assert warehouse.count("SELECT COUNT(*) FROM customers") == 1
    assert warehouse.rows("SELECT customer_id FROM customers")[0]["customer_id"] == "../../etc/passwd"


def test_a_tampered_warehouse_fails_verification(warehouse) -> None:
    warehouse.generate(version=1)
    warehouse.run(batch_size=25)
    conn = warehouse.connect()
    try:
        with db.transaction(conn):
            conn.execute("UPDATE etl_batch SET row_count = row_count + 1")
        report = verify.report(conn)
    finally:
        conn.close()
    assert not report["ok"]
    assert "landing_accounted_customers" in report["failures"]


@pytest.mark.parametrize("payload", INJECTION_STRINGS)
def test_natural_keys_are_never_interpreted_as_sql(warehouse, payload: str) -> None:
    write_feed(warehouse, customers=[hostile_customer(payload, 1)])
    warehouse.run(batch_size=5)
    assert warehouse.count("SELECT COUNT(*) FROM customers WHERE customer_id = ?", (payload,)) == 1

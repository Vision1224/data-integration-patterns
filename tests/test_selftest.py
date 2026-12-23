"""The installation self-check: ``dip selftest``.

It is the release gate an operator runs after installing, so the test asserts both
directions: it passes on a healthy installation, and it reports a failure instead of
raising a traceback when the environment is wrong.
"""

from __future__ import annotations

import json

from dip import cli, selftest

REQUIRED_CHECKS = {
    "runtime",
    "deterministic_feed",
    "first_run",
    "rows_accounted",
    "repeat_run_is_idempotent",
    "warehouse_verified",
    "source_reconciled",
    "backup_verified",
    "restore_verified",
    "restored_copy_reconciled",
    "resume_from_restored",
    "no_duplicate_keys",
}


def test_selftest_passes_and_keeps_its_artifacts(tmp_path, capsys) -> None:
    workdir = tmp_path / "artifacts"

    assert cli.main(["selftest", "--workdir", str(workdir)]) == 0

    output = capsys.readouterr().out
    assert "SELFTEST PASSED" in output
    assert "[FAIL]" not in output
    assert (workdir / "warehouse.db").exists()
    assert (workdir / "restored.db").exists()
    assert (workdir / "backup" / "manifest.json").exists()


def test_selftest_json_is_machine_readable_and_cleans_up(capsys) -> None:
    assert cli.main(["selftest", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)

    assert payload["ok"] is True
    assert payload["failures"] == []
    assert payload["workdir_removed"] is True
    assert {check["name"] for check in payload["checks"]} == REQUIRED_CHECKS
    assert payload["evidence"]["final_counts"]["customers"] == 116
    assert payload["evidence"]["final_counts"]["orders"] == 294


def test_selftest_reports_a_bad_workdir_without_raising(tmp_path, capsys) -> None:
    blocked = tmp_path / "a-file"
    blocked.write_text("not a directory", encoding="utf-8")

    assert cli.main(["selftest", "--workdir", str(blocked)]) == 1

    output = capsys.readouterr().out
    assert "SELFTEST FAILED: completed" in output


def test_selftest_is_repeatable(tmp_path) -> None:
    first = selftest.run(workdir=tmp_path / "one")
    second = selftest.run(workdir=tmp_path / "two")

    assert first["ok"] and second["ok"]
    assert [(check["name"], check["ok"]) for check in first["checks"]] == [
        (check["name"], check["ok"]) for check in second["checks"]
    ]
    assert first["evidence"]["final_counts"] == second["evidence"]["final_counts"]
    assert first["evidence"]["entities"] == second["evidence"]["entities"], (
        "the same seed must reconcile to the same numbers"
    )

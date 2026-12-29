"""Bad input gets one short message and a non-zero exit, never a traceback."""

from __future__ import annotations

import pytest

from dip.cli import main


@pytest.fixture(autouse=True)
def _in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert main(["generate", "--out", "feed", "--version", "1"]) == 0


def _fails(capsys, argv, *expected):
    capsys.readouterr()
    assert main(argv) != 0
    err = capsys.readouterr().err
    assert err.startswith("error: ") and len(err.splitlines()) == 1, err
    for text in expected:
        assert text in err


@pytest.mark.parametrize(
    "argv, expected",
    [
        (["run", "--source-dir", "nope"], "source file not found"),
        (["run", "--source-dir", "feed", "--batch-size", "0"], "batch size must be positive"),
        (["generate", "--out", "feed/crm_customers.csv"], "crm_customers.csv"),
    ],
)
def test_bad_input_is_reported_briefly(capsys, argv, expected):
    _fails(capsys, argv, expected)


def test_a_file_that_is_not_a_database(tmp_path, capsys):
    (tmp_path / "bad.db").write_text("not a database, just some text\n" * 20)
    _fails(capsys, ["status", "--db", "bad.db"], "not a database")


@pytest.mark.parametrize("content", [b"x,y\n1,2\n", b"\xff\xfe\x00\n"])
def test_a_broken_feed(tmp_path, capsys, content):
    (tmp_path / "feed" / "crm_customers.csv").write_bytes(content)
    _fails(capsys, ["run", "--source-dir", "feed"])


def test_a_failed_run_releases_the_pipeline(capsys):
    assert main(["run", "--source-dir", "nope"]) != 0
    assert main(["run", "--source-dir", "feed"]) == 0


def test_reconcile_with_a_missing_feed(capsys):
    assert main(["run", "--source-dir", "feed"]) == 0
    _fails(capsys, ["reconcile", "--source-dir", "nope"], "crm_customers.csv")


@pytest.mark.parametrize(
    "argv",
    [
        ["status"],
        ["verify"],
        ["reconcile", "--source-dir", "feed"],
        ["quarantine", "list"],
        ["quarantine", "export"],
        ["quarantine", "replay"],
        ["quarantine", "discard", "--id", "1"],
        ["reset", "--yes"],
    ],
)
def test_commands_do_not_create_a_missing_database(tmp_path, capsys, argv):
    _fails(capsys, [*argv, "--db", "typo.db"], "database not found: typo.db")
    assert not (tmp_path / "typo.db").exists()


def test_a_refused_restore_says_why(capsys):
    _fails(capsys, ["restore", "--from", "nope"], "manifest.json", "not a dip backup")

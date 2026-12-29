"""Bad input gets one short message and a non-zero exit, never a traceback."""

from __future__ import annotations

import json

import pytest

from dip.cli import main


@pytest.fixture(autouse=True)
def _in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert main(["generate", "--out", "feed", "--version", "1"]) == 0


def _fails(capsys, argv, *expected, code=1):
    capsys.readouterr()
    assert main(argv) == code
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
    _fails(capsys, ["restore", "--from", "nope"], "manifest.json", "not a dip backup", code=3)


def test_an_oversized_csv_field(tmp_path, capsys):
    feed = tmp_path / "feed" / "crm_customers.csv"
    header = feed.read_text().splitlines()[0]
    feed.write_text(header + "\n" + "x" * 200_000 + "\n")
    _fails(capsys, ["run", "--source-dir", "feed"], "field larger than field limit")


@pytest.mark.parametrize(
    "argv",
    [
        ["generate", "--out", "g", "--customers", "0"],
        ["generate", "--out", "g", "--customers", "39"],
        ["generate", "--out", "g", "--orders", "-3"],
        ["run", "--source-dir", "feed", "--lease-seconds", "999999999999"],
        ["run", "--source-dir", "feed", "--lookback", "999999999999999"],
    ],
)
def test_out_of_range_numbers(capsys, argv):
    assert main(["run", "--source-dir", "feed"]) == 0
    _fails(capsys, argv)


def test_the_smallest_documented_feed_generates():
    assert main(["generate", "--out", "g", "--customers", "40", "--orders", "36", "--version", "2"]) == 0


@pytest.mark.parametrize(
    "argv",
    [
        ["run", "--source-dir", "feed", "--lease-seconds", "-5"],
        ["run", "--source-dir", "feed", "--max-batches", "-1"],
        ["status", "--limit", "99999999999999999999"],
        ["quarantine", "list", "--limit", "99999999999999999999"],
        ["quarantine", "discard", "--id", "99999999999999999999"],
    ],
)
def test_impossible_arguments_are_usage_errors(capsys, argv):
    with pytest.raises(SystemExit) as exit_info:
        main(argv)
    assert exit_info.value.code == 2
    assert "Traceback" not in capsys.readouterr().err


def _snapshot(capsys):
    assert main(["run", "--source-dir", "feed"]) == 0
    assert main(["backup", "--out", "snap"]) == 0
    assert main(["init", "--db", "target.db"]) == 0
    capsys.readouterr()


@pytest.mark.parametrize(
    "damage",
    [
        lambda m: [],
        lambda m: {"format": m["format"]},
        lambda m: {**m, "database": "warehouse.db"},
        lambda m: {key: value for key, value in m.items() if key != "counts"},
        lambda m: {**m, "counts": {}},
        lambda m: {**m, "counts": {k: v for k, v in m["counts"].items() if k != "orders"}},
        lambda m: {**m, "checkpoints": [1]},
        lambda m: {**m, "checkpoints": []},
    ],
)
def test_a_damaged_manifest_is_refused_before_the_target_is_touched(tmp_path, capsys, damage):
    _snapshot(capsys)
    path = tmp_path / "snap" / "manifest.json"
    path.write_text(json.dumps(damage(json.loads(path.read_text()))))
    before = (tmp_path / "target.db").read_bytes()

    assert main(["restore", "--from", "snap", "--db", "target.db"]) == 3

    err = capsys.readouterr().err
    assert err.startswith("error: refusing to restore") or err.startswith("error: unsupported"), err
    assert len(err.splitlines()) == 1
    assert (tmp_path / "target.db").read_bytes() == before


def test_a_deeply_nested_manifest_is_refused(tmp_path, capsys):
    (tmp_path / "snap").mkdir()
    (tmp_path / "snap" / "manifest.json").write_text("[" * 100_000)
    _fails(capsys, ["restore", "--from", "snap", "--db", "new.db"], "unreadable manifest", code=3)
    assert not (tmp_path / "new.db").exists()

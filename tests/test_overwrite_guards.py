"""No command may write its output over the warehouse it is reading."""

from __future__ import annotations

import json
import os

import pytest

from dip.cli import main


@pytest.fixture(autouse=True)
def _warehouse(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert main(["generate", "--out", "feed", "--version", "1"]) == 0
    (tmp_path / "d").mkdir()
    assert main(["run", "--db", "d/warehouse.db", "--source-dir", "feed"]) == 0
    capsys.readouterr()


def _still_intact(capsys):
    assert main(["verify", "--db", "d/warehouse.db"]) == 0
    capsys.readouterr()


def _refused(capsys, argv):
    assert main(argv) == 1
    err = capsys.readouterr().err
    assert err.startswith("error: ") and "the database itself" in err and len(err.splitlines()) == 1, err
    _still_intact(capsys)


@pytest.mark.parametrize(
    "out", ["d/warehouse.db", "./d/warehouse.db", "d/../d/warehouse.db",
            "d/warehouse.db-wal", "d/warehouse.db-shm"]
)
def test_export_will_not_overwrite_the_database(capsys, out):
    _refused(capsys, ["quarantine", "export", "--db", "d/warehouse.db", "--out", out])


@pytest.mark.parametrize("make_link", [os.symlink, os.link])
def test_export_follows_links_to_the_database(tmp_path, capsys, make_link):
    make_link(tmp_path / "d" / "warehouse.db", tmp_path / "alias.csv")
    _refused(capsys, ["quarantine", "export", "--db", "d/warehouse.db", "--out", "alias.csv"])


@pytest.mark.parametrize("out", ["d", "./d", "d/../d"])
def test_backup_will_not_snapshot_onto_the_live_database(tmp_path, capsys, out):
    _refused(capsys, ["backup", "--db", "d/warehouse.db", "--out", out])
    assert not (tmp_path / "d" / "manifest.json").exists()


@pytest.mark.parametrize("name", ["warehouse.db", "manifest.json"])
def test_backup_will_not_write_through_a_link_to_the_database(tmp_path, capsys, name):
    (tmp_path / "snap").mkdir()
    os.link(tmp_path / "d" / "warehouse.db", tmp_path / "snap" / name)
    _refused(capsys, ["backup", "--db", "d/warehouse.db", "--out", "snap"])


def test_ordinary_outputs_still_work():
    assert main(["quarantine", "export", "--db", "d/warehouse.db", "--out", "d/q.csv"]) == 0
    assert main(["backup", "--db", "d/warehouse.db", "--out", "snap"]) == 0
    assert main(["backup", "--db", "d/warehouse.db", "--out", "snap"]) == 0


def _damaged(tmp_path, capsys, change):
    assert main(["backup", "--db", "d/warehouse.db", "--out", "snap"]) == 0
    assert main(["init", "--db", "target.db"]) == 0
    path = tmp_path / "snap" / "manifest.json"
    manifest = json.loads(path.read_text())
    change(manifest)
    path.write_text(json.dumps(manifest))
    before = (tmp_path / "target.db").read_bytes()
    capsys.readouterr()

    assert main(["restore", "--from", "snap", "--db", "target.db"]) == 3

    err = capsys.readouterr().err
    assert err.startswith("error: refusing to restore") and len(err.splitlines()) == 1, err
    assert (tmp_path / "target.db").read_bytes() == before


@pytest.mark.parametrize(
    "name", ["", ".", "..", "x" * 400, "a\nb", "../d/warehouse.db", "/etc/hostname", 7]
)
def test_the_artifact_must_be_a_plain_file_name(tmp_path, capsys, name):
    _damaged(tmp_path, capsys, lambda m: m["database"].update(file=name))


@pytest.mark.parametrize("field", ["sha256", "size"])
def test_a_newline_in_a_manifest_value_stays_on_one_line(tmp_path, capsys, field):
    _damaged(tmp_path, capsys, lambda m: m["database"].update({field: "a\nb"}))


@pytest.mark.parametrize("stamp", ["0001-01-01T00:00:00+23:59", "9999-12-31T23:59:59-23:59"])
def test_an_impossible_checkpoint_time_is_a_damaged_backup(tmp_path, capsys, stamp):
    _damaged(tmp_path, capsys, lambda m: m["checkpoints"][0].update(watermark_ts=stamp))


def test_a_directory_in_place_of_the_artifact(tmp_path, capsys):
    def swap(manifest):
        (tmp_path / "snap" / "warehouse.db").unlink()
        (tmp_path / "snap" / "warehouse.db").mkdir()

    _damaged(tmp_path, capsys, swap)

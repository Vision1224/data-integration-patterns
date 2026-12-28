"""Snapshots must be verifiable artifacts, and restores must be refusals first.

A backup that cannot be trusted is worse than no backup, so these tests attack the
artifact as well as reading it: a tampered byte, a missing manifest, an uncommitted
write, a live lease, a stale WAL sidecar and a future schema version. Each case asserts
the refusal *and* that the target database was left alone.
"""

from __future__ import annotations

import json
import sqlite3

import pytest

from dip import backup, cli, db, reconcile, runlog, verify


def snapshot_warehouse(warehouse, name: str = "snapshot") -> "backup.Path":
    return backup.create(warehouse.db_path, warehouse.root / name, label="test")


def counts_of(path) -> dict[str, int]:
    conn = db.connect(path)
    try:
        return backup.counts(conn)
    finally:
        conn.close()


def verified(path) -> bool:
    conn = db.connect(path)
    try:
        return bool(verify.report(conn)["ok"])
    finally:
        conn.close()


def test_a_snapshot_describes_the_warehouse_it_copied(loaded) -> None:
    manifest = snapshot_warehouse(loaded)
    artifact = loaded.root / "snapshot" / backup.DB_FILE

    assert manifest["format"] == backup.FORMAT
    assert manifest["integrity"]["integrity_check"] == "ok"
    assert manifest["integrity"]["foreign_key_violations"] == 0
    assert manifest["verify_ok"] is True
    assert manifest["database"]["sha256"] == backup.sha256(artifact)
    assert manifest["database"]["size"] == artifact.stat().st_size
    assert manifest["counts"] == counts_of(loaded.db_path)

    conn = loaded.connect()
    try:
        assert manifest["counts"]["customers"] == 116
        assert manifest["counts"]["orders"] == 294
        assert manifest["counts"]["etl_landing"] == 422
        assert manifest["checkpoints"] == backup.checkpoints(conn)
        ledger = conn.execute(backup.LEDGER_SQL).fetchone()
        assert manifest["ledger"]["row_count"] == ledger["row_count"]
    finally:
        conn.close()


def test_a_snapshot_is_one_self_contained_file(loaded) -> None:
    snapshot_warehouse(loaded)
    directory = loaded.root / "snapshot"

    assert sorted(path.name for path in directory.iterdir()) == sorted(
        [backup.DB_FILE, backup.MANIFEST_FILE]
    )
    conn = sqlite3.connect(str(directory / backup.DB_FILE))
    try:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 294
    finally:
        conn.close()


def test_a_snapshot_excludes_an_uncommitted_write(loaded) -> None:
    writer = db.connect(loaded.db_path)
    try:
        writer.execute("BEGIN IMMEDIATE")
        writer.execute(
            "INSERT INTO customers SELECT 'C-UNCOMMITTED', email, full_name, country, segment, "
            "is_deleted, source_created_at, source_updated_at, content_hash, row_version, "
            "first_seen_run, last_seen_run, last_batch_id, loaded_at FROM customers LIMIT 1"
        )
        manifest = snapshot_warehouse(loaded)
    finally:
        writer.execute("ROLLBACK")
        writer.close()

    restored = loaded.root / "restored.db"
    backup.restore(loaded.root / "snapshot", restored)
    conn = db.connect(restored)
    try:
        assert conn.execute("SELECT COUNT(*) FROM customers WHERE customer_id = 'C-UNCOMMITTED'").fetchone()[0] == 0
    finally:
        conn.close()
    assert manifest["counts"]["customers"] == 116


def test_restore_into_a_new_path_reproduces_the_warehouse(loaded) -> None:
    snapshot_warehouse(loaded)
    restored = loaded.root / "restored.db"

    result = backup.restore(loaded.root / "snapshot", restored)

    assert result["ok"], result["failures"]
    assert result["replaced_existing"] is False
    assert result["counts"] == counts_of(loaded.db_path)
    assert verified(restored)
    conn = db.connect(restored)
    try:
        assert reconcile.reconcile(conn, loaded.source_dir)["ok"]
    finally:
        conn.close()


def test_restore_refuses_a_tampered_artifact(loaded) -> None:
    snapshot_warehouse(loaded)
    target = loaded.db_path
    before = backup.sha256(target)

    artifact = loaded.root / "snapshot" / backup.DB_FILE
    data = bytearray(artifact.read_bytes())
    data[4096] ^= 0xFF
    artifact.write_bytes(bytes(data))

    with pytest.raises(backup.BackupCorrupt) as error:
        backup.restore(loaded.root / "snapshot", target)
    assert "artifact_checksum" in str(error.value)
    assert backup.sha256(target) == before, "the target was not touched"


def test_restore_refuses_a_missing_manifest(loaded) -> None:
    (loaded.root / "empty").mkdir()
    with pytest.raises(backup.BackupCorrupt):
        backup.restore(loaded.root / "empty", loaded.db_path)


def test_restore_refuses_a_newer_schema(loaded) -> None:
    snapshot_warehouse(loaded)
    artifact = loaded.root / "snapshot" / backup.DB_FILE
    conn = sqlite3.connect(str(artifact))
    try:
        conn.execute("UPDATE etl_schema SET version = 99")
        conn.commit()
    finally:
        conn.close()
    manifest_path = loaded.root / "snapshot" / backup.MANIFEST_FILE
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["database"]["sha256"] = backup.sha256(artifact)
    manifest["database"]["size"] = artifact.stat().st_size
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(backup.BackupCorrupt) as error:
        backup.restore(loaded.root / "snapshot", loaded.root / "restored.db")
    assert "schema_supported" in str(error.value)


def test_restore_refuses_a_live_lease_and_force_overrides_it(loaded) -> None:
    snapshot_warehouse(loaded)
    conn = db.connect(loaded.db_path)
    try:
        with db.transaction(conn):
            runlog.start_run(conn, "sales", lease_seconds=300)
    finally:
        conn.close()

    assert backup.live_lease(loaded.db_path) is not None
    with pytest.raises(backup.RestoreBlocked):
        backup.restore(loaded.root / "snapshot", loaded.db_path)

    forced = backup.restore(loaded.root / "snapshot", loaded.db_path, force=True)
    assert forced["ok"], forced["failures"]
    assert forced["replaced_existing"] is True
    assert backup.live_lease(loaded.db_path) is None


def test_restore_expires_the_snapshotted_lease_and_keeps_the_fence(loaded) -> None:
    conn = db.connect(loaded.db_path)
    try:
        with db.transaction(conn):
            handle = runlog.start_run(conn, "sales", lease_seconds=300)
    finally:
        conn.close()
    snapshot_warehouse(loaded)

    restored = loaded.root / "restored.db"
    result = backup.restore(loaded.root / "snapshot", restored)

    assert result["ok"], result["failures"]
    assert [row["fence"] for row in result["leases"]] == [handle.fence]
    assert all(row["lease_expires_at"] == backup.EXPIRED_LEASE for row in result["leases"])

    takeover = db.connect(restored)
    try:
        with db.transaction(takeover):
            next_handle = runlog.start_run(takeover, "sales", lease_seconds=300)
        assert next_handle.fence == handle.fence + 1, "the fence keeps moving forward"
        with db.transaction(takeover):
            runlog.close_run(takeover, next_handle, "succeeded")
    finally:
        takeover.close()


def test_restore_recovers_a_broken_file_with_stale_sidecars(loaded) -> None:
    """The main file is unreadable, so only the sidecars remain: both must be replaced."""
    snapshot_warehouse(loaded)
    target = loaded.root / "broken.db"
    target.write_bytes(b"this is not a database")
    sidecar = target.with_name(target.name + "-wal")
    sidecar.write_bytes(b"stale wal from a previous incarnation of this file")

    result = backup.restore(loaded.root / "snapshot", target)

    assert result["ok"], result["failures"]
    assert result["replaced_existing"] is True
    assert not sidecar.exists()
    assert str(sidecar) in result["removed_sidecars"]
    assert not target.with_name(target.name + "-shm").exists()
    assert verified(target)
    assert counts_of(target) == result["counts"]


def test_a_snapshot_does_not_take_the_lease_or_write(loaded) -> None:
    conn = loaded.connect()
    try:
        before = (
            conn.execute("SELECT COUNT(*) FROM etl_run").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM etl_lock").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM etl_batch").fetchone()[0],
        )
    finally:
        conn.close()

    snapshot_warehouse(loaded)

    conn = loaded.connect()
    try:
        after = (
            conn.execute("SELECT COUNT(*) FROM etl_run").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM etl_lock").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM etl_batch").fetchone()[0],
        )
    finally:
        conn.close()
    assert after == before


def test_a_failed_switch_leaves_the_target_alone(loaded) -> None:
    """The switch is one rename: if it cannot happen, nothing else may be lost."""
    snapshot_warehouse(loaded)
    target = loaded.root / "occupied.db"
    target.mkdir()
    (target / "keep.txt").write_text("the operator's data", encoding="utf-8")

    with pytest.raises(OSError):
        backup.restore(loaded.root / "snapshot", target)

    assert (target / "keep.txt").read_text(encoding="utf-8") == "the operator's data"
    leftovers = [path.name for path in loaded.root.iterdir() if ".restore-tmp" in path.name]
    assert leftovers == [], "the staging copy is cleaned up"


def test_backup_and_restore_cli_exit_codes(loaded, capsys) -> None:
    snapshot = loaded.root / "cli-snapshot"
    assert cli.main(["backup", "--db", str(loaded.db_path), "--out", str(snapshot)]) == 0
    assert "VERIFIED" in capsys.readouterr().out

    restored = loaded.root / "cli-restored.db"
    assert cli.main(["restore", "--db", str(restored), "--from", str(snapshot)]) == 0
    assert "RESTORED" in capsys.readouterr().out

    conn = db.connect(restored)
    try:
        with db.transaction(conn):
            runlog.start_run(conn, "sales", lease_seconds=300)
    finally:
        conn.close()
    assert cli.main(["restore", "--db", str(restored), "--from", str(snapshot)]) == 2
    assert "leased" in capsys.readouterr().err

    tampered = loaded.root / "cli-tampered"
    backup.create(loaded.db_path, tampered)
    artifact = tampered / backup.DB_FILE
    artifact.write_bytes(artifact.read_bytes()[:4096])
    assert cli.main(["restore", "--db", str(loaded.root / "x.db"), "--from", str(tampered)]) == 3
    assert "refusing to restore" in capsys.readouterr().err


def test_backup_requires_an_existing_database(tmp_path, capsys) -> None:
    assert cli.main(["backup", "--db", str(tmp_path / "absent.db"), "--out", str(tmp_path / "o")]) == 1
    assert "database not found" in capsys.readouterr().err

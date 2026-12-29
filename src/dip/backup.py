"""Snapshot backup and verified restore.

A restore is only trustworthy if the artifact is, so a backup is *described* as well as
copied: ``manifest.json`` records the SHA-256 of the database file, the row counts, the
checkpoint positions, the ledger totals and the outcome of the same consistency checks
``dip verify`` runs. Restore refuses anything that does not match its own manifest.

Two SQLite details make the difference between a working restore and a corrupt one:

* The copy is taken with the online backup API, which reads a single consistent
  snapshot. Copying the file with ``cp`` while a writer is active can capture a page in
  mid-flight.
* A restored database must not be left next to the *previous* database's ``-wal`` and
  ``-shm`` files. SQLite would replay that stale WAL against the new main file. The
  sidecars are removed before the new file is moved into place, and the snapshot itself
  is written as a single self-contained file (journal mode ``DELETE``).

Restore is an offline operation. It refuses to replace a database whose pipeline lease
is live, because the running process holds the old file open and its work would be
silently dropped. The snapshot's own lease row is expired rather than deleted, so the
fence counter keeps increasing across a restore and a writer fenced out before the
restore stays fenced out after it.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
from pathlib import Path

from . import __version__, db, schema
from .timeutil import parse_ts, utcnow_iso
from .verify import Check, failures, report as verify_report

FORMAT = "dip-backup/1"
DB_FILE = "warehouse.db"
MANIFEST_FILE = "manifest.json"
EXPIRED_LEASE = "1970-01-01T00:00:00.000000Z"

COUNT_TABLES = (
    "customers",
    "orders",
    "etl_schema",
    "etl_run",
    "etl_lock",
    "etl_checkpoint",
    "etl_batch",
    "etl_landing",
    "etl_quarantine",
)

COUNT_SQL = {
    "customers": "SELECT COUNT(*) FROM customers",
    "orders": "SELECT COUNT(*) FROM orders",
    "etl_schema": "SELECT COUNT(*) FROM etl_schema",
    "etl_run": "SELECT COUNT(*) FROM etl_run",
    "etl_lock": "SELECT COUNT(*) FROM etl_lock",
    "etl_checkpoint": "SELECT COUNT(*) FROM etl_checkpoint",
    "etl_batch": "SELECT COUNT(*) FROM etl_batch",
    "etl_landing": "SELECT COUNT(*) FROM etl_landing",
    "etl_quarantine": "SELECT COUNT(*) FROM etl_quarantine",
}

CHECKPOINTS_SQL = (
    "SELECT pipeline, entity, watermark_ts, watermark_key, rows_committed, batches "
    "FROM etl_checkpoint ORDER BY pipeline, entity"
)

LEDGER_SQL = (
    "SELECT COUNT(*) AS batches, COALESCE(SUM(row_count), 0) AS row_count, "
    "COALESCE(SUM(loaded), 0) AS loaded, COALESCE(SUM(quarantined), 0) AS quarantined, "
    "COALESCE(SUM(skipped), 0) AS skipped FROM etl_batch"
)

SCHEMA_VERSION_SQL = "SELECT MAX(version) FROM etl_schema"

LIVE_LEASE_SQL = (
    "SELECT pipeline, run_id, lease_expires_at FROM etl_lock WHERE lease_expires_at > ?"
)

EXPIRE_LEASES_SQL = "UPDATE etl_lock SET lease_expires_at = ?"

LEASE_ROWS_SQL = "SELECT pipeline, run_id, fence, lease_expires_at FROM etl_lock ORDER BY pipeline"

INTEGRITY_SQL = "PRAGMA integrity_check"
QUICK_CHECK_SQL = "PRAGMA quick_check"
FOREIGN_KEYS_SQL = "PRAGMA foreign_key_check"


class BackupError(RuntimeError):
    """Base class for backup and restore refusals."""


class BackupCorrupt(BackupError):
    """The artifact does not match its manifest, or is not a usable database."""


class RestoreBlocked(BackupError):
    """The target cannot be replaced while its pipeline lease is live."""


def sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _row(row: sqlite3.Row) -> dict[str, object]:
    return {key: row[key] for key in row.keys()}


def counts(conn: sqlite3.Connection) -> dict[str, int]:
    return {table: int(conn.execute(COUNT_SQL[table]).fetchone()[0]) for table in COUNT_TABLES}


def checkpoints(conn: sqlite3.Connection) -> list[dict[str, object]]:
    return [_row(row) for row in conn.execute(CHECKPOINTS_SQL)]


def _normalised_checkpoints(rows: list[dict]) -> list[dict]:
    """Compare checkpoint positions by instant, not by stored spelling.

    A snapshot taken before timestamps kept fractional seconds records the legacy shorter
    watermark. Opening it upgrades the database, so the comparison must normalise both
    sides rather than reject a faithful restore.
    """
    normalised = []
    for row in rows:
        item = dict(row)
        item["watermark_ts"] = parse_ts(item.get("watermark_ts")) or item.get("watermark_ts") or ""
        normalised.append(item)
    return normalised


def _counts_match(
    restored: dict[str, int], expected: dict[str, int], *, allow_schema_growth: bool = False
) -> bool:
    """Compare table counts, optionally forgiving the schema history table.

    Opening an older artifact appends this release's version row, so a restore that has
    already migrated legitimately has one more ``etl_schema`` row than the manifest.
    Inspecting the untouched artifact is exact; only the post-migration comparison may
    forgive that bookkeeping row. Every data and control table still has to match.
    """
    for table in COUNT_TABLES:
        if table == "etl_schema" and allow_schema_growth:
            if restored[table] < expected[table]:
                return False
        elif restored[table] != expected[table]:
            return False
    return True


def fence_values(conn: sqlite3.Connection) -> dict[str, int]:
    return {row["pipeline"]: row["fence"] for row in conn.execute(LEASE_ROWS_SQL)}


def create(db_path: str | Path, out_dir: str | Path, label: str | None = None) -> dict[str, object]:
    """Write a verified snapshot of ``db_path`` into ``out_dir``."""
    source = Path(db_path)
    if not source.exists():
        raise BackupError(f"database not found: {source}")

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    artifact = out / DB_FILE
    sidecars = [out / f"{DB_FILE}{suffix}" for suffix in ("-wal", "-shm", "-journal")]
    for path in (artifact, out / MANIFEST_FILE, *sidecars):
        if db.is_database_file(path, source):
            raise BackupError(f"refusing to write {path}: it is the database itself")

    live = db.connect(source)
    try:
        destination = sqlite3.connect(str(artifact))
        try:
            live.backup(destination)
        finally:
            destination.close()
    finally:
        live.close()

    copy = sqlite3.connect(str(artifact))
    copy.row_factory = sqlite3.Row
    try:
        # A single self-contained file: checkpointed out of WAL, no sidecars to ship.
        copy.execute("PRAGMA journal_mode = DELETE")
        copy.execute("PRAGMA synchronous = FULL")
        integrity = copy.execute(INTEGRITY_SQL).fetchone()[0]
        quick = copy.execute(QUICK_CHECK_SQL).fetchone()[0]
        foreign_keys = len(list(copy.execute(FOREIGN_KEYS_SQL)))
        snapshot_counts = counts(copy)
        snapshot_checkpoints = checkpoints(copy)
        ledger = _row(copy.execute(LEDGER_SQL).fetchone())
        version = copy.execute(SCHEMA_VERSION_SQL).fetchone()[0]
        fences = fence_values(copy)
        report = verify_report(copy)
    finally:
        copy.close()

    manifest = {
        "format": FORMAT,
        "dip_version": __version__,
        "created_at": utcnow_iso(),
        "label": label,
        "database": {
            "file": DB_FILE,
            "size": artifact.stat().st_size,
            "sha256": sha256(artifact),
            "journal_mode": "delete",
        },
        "schema_version": version,
        "integrity": {
            "integrity_check": integrity,
            "quick_check": quick,
            "foreign_key_violations": foreign_keys,
        },
        "counts": snapshot_counts,
        "checkpoints": snapshot_checkpoints,
        "ledger": ledger,
        "fences": fences,
        "verify_ok": bool(report["ok"]),
        "verify_failures": list(report["failures"]),
    }
    (out / MANIFEST_FILE).write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    manifest["path"] = str(out)
    return manifest


def _manifest_problem(manifest: dict) -> str | None:
    """Name the first part of a manifest that restore could not safely read."""
    database = manifest.get("database")
    if not isinstance(database, dict) or not {"file", "sha256", "size"} <= database.keys():
        return "has no usable 'database' entry"
    name = database["file"]
    if (
        not isinstance(name, str)
        or name in ("", ".", "..")
        or name != Path(name).name
        or not name.isprintable()
        or len(name) > 200
    ):
        return "names an artifact that is not a plain file name"
    counts = manifest.get("counts")
    if not isinstance(counts, dict) or not set(COUNT_TABLES) <= counts.keys():
        return "has no usable 'counts' entry"
    rows = manifest.get("checkpoints")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        return "has no usable 'checkpoints' entry"
    return None


def load_manifest(backup_dir: str | Path) -> dict[str, object]:
    path = Path(backup_dir) / MANIFEST_FILE
    if not path.exists():
        raise BackupCorrupt(f"no {MANIFEST_FILE} in {backup_dir}: not a dip backup")
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError) as exc:
        raise BackupCorrupt(f"unreadable manifest {path}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise BackupCorrupt(f"refusing to restore {backup_dir}: the manifest is not an object")
    if manifest.get("format") != FORMAT:
        raise BackupCorrupt(f"unsupported backup format {manifest.get('format')!r} (want {FORMAT})")
    problem = _manifest_problem(manifest)
    if problem:
        raise BackupCorrupt(f"refusing to restore {backup_dir}: manifest {problem}")
    return manifest


def inspect(backup_dir: str | Path) -> dict[str, object]:
    """Check an artifact against its manifest without touching any database."""
    checks: list[Check] = []
    try:
        manifest = load_manifest(backup_dir)
    except BackupCorrupt as exc:
        return {"ok": False, "manifest": None, "checks": [
            Check("manifest", False, str(exc)).as_dict()
        ], "failures": ["manifest"]}

    artifact = Path(backup_dir) / str(manifest["database"]["file"])

    def add(name: str, ok: bool, detail: str) -> None:
        checks.append(Check(name, ok, detail))

    add("artifact_present", artifact.is_file(), f"{artifact} is a file")
    if artifact.is_file():
        try:
            digest = sha256(artifact)
            add(
                "artifact_checksum",
                digest == manifest["database"]["sha256"],
                f"sha256 {digest[:16]}... vs manifest {str(manifest['database']['sha256'])[:16]}...",
            )
            add(
                "artifact_size",
                artifact.stat().st_size == manifest["database"]["size"],
                f"{artifact.stat().st_size} bytes vs manifest {manifest['database']['size']}",
            )
            try:
                copy = sqlite3.connect(artifact.resolve().as_uri() + "?mode=ro", uri=True)
                copy.row_factory = sqlite3.Row
                try:
                    integrity = copy.execute(INTEGRITY_SQL).fetchone()[0]
                    foreign_keys = len(list(copy.execute(FOREIGN_KEYS_SQL)))
                    snapshot_counts = counts(copy)
                    version = copy.execute(SCHEMA_VERSION_SQL).fetchone()[0]
                    snapshot_positions = _normalised_checkpoints(checkpoints(copy))
                finally:
                    copy.close()
                add("integrity_check", integrity == "ok", f"PRAGMA integrity_check = {integrity}")
                add(
                    "foreign_keys",
                    foreign_keys == 0,
                    f"{foreign_keys} foreign key violations",
                )
                add(
                    "counts_match_manifest",
                    _counts_match(snapshot_counts, manifest["counts"]),
                    f"{snapshot_counts} vs manifest {manifest['counts']}",
                )
                matches = snapshot_positions == _normalised_checkpoints(manifest["checkpoints"])
                add(
                    "checkpoints_match_manifest",
                    matches,
                    f"{len(snapshot_positions)} checkpoint rows "
                    + ("match the manifest" if matches else "differ from the manifest"),
                )
                add(
                    "schema_supported",
                    version is not None and version <= schema.SCHEMA_VERSION,
                    f"backup schema {version}, toolkit schema {schema.SCHEMA_VERSION}",
                )
            except sqlite3.Error as exc:
                add("integrity_check", False, f"cannot read the artifact as a database: {exc}")
        except (OSError, OverflowError, TypeError, ValueError) as exc:
            add("artifact_readable", False, f"cannot check the artifact: {exc}")

    failed = failures(checks)

    return {
        "ok": not failed,
        "manifest": manifest,
        "checks": [check.as_dict() for check in checks],
        "failures": [check.name for check in failed],
    }


def live_lease(db_path: str | Path) -> dict[str, object] | None:
    """Return the live lease of ``db_path``, if one is held."""
    path = Path(db_path)
    if not path.exists():
        return None
    try:
        conn = db.connect(path)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute(LIVE_LEASE_SQL, (utcnow_iso(),)).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return None if row is None else _row(row)


def restore(
    backup_dir: str | Path, db_path: str | Path, force: bool = False
) -> dict[str, object]:
    """Replace ``db_path`` with the snapshot in ``backup_dir``."""
    inspection = inspect(backup_dir)
    if not inspection["ok"]:
        reasons = "; ".join(
            f"{check['name']}: {check['detail']}"
            for check in inspection["checks"]
            if not check["ok"]
        )
        reasons = " ".join(reasons.split())  # keep the refusal to one line
        raise BackupCorrupt(f"refusing to restore {backup_dir}: {reasons}")
    manifest = inspection["manifest"]
    assert manifest is not None  # inspection proved it loads
    artifact = Path(backup_dir) / str(manifest["database"]["file"])

    # Restore into the file a symlink points at, so the link and every path to it agree.
    target = Path(os.path.realpath(db_path))
    if target.exists() and not force:
        lease = live_lease(target)
        if lease is not None:
            raise RestoreBlocked(
                f"pipeline {lease['pipeline']!r} is leased by run {lease['run_id']} until "
                f"{lease['lease_expires_at']}: stop the writer or pass --force"
            )

    replaced = target.exists()
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.with_name(target.name + ".restore-tmp")
    blocked = target.with_name(target.name + "-wal")
    shared = target.with_name(target.name + "-shm")

    shutil.copyfile(artifact, staging)
    with staging.open("rb") as handle:
        os.fsync(handle.fileno())

    if target.exists():
        _checkpoint_target(target)

    removed_sidecars = []
    for sidecar in (blocked, shared):
        if sidecar.exists():
            sidecar.unlink()
            removed_sidecars.append(str(sidecar))

    try:
        os.replace(staging, target)
    except OSError:
        staging.unlink(missing_ok=True)
        raise
    _fsync_directory(target.parent)

    conn = db.connect(target)
    try:
        before = conn.execute(SCHEMA_VERSION_SQL).fetchone()[0]
        schema.init_db(conn)
        after = conn.execute(SCHEMA_VERSION_SQL).fetchone()[0]
        with db.transaction(conn):
            expired = conn.execute(
                EXPIRE_LEASES_SQL, (EXPIRED_LEASE,)
            ).rowcount
            leases = [_row(row) for row in conn.execute(LEASE_ROWS_SQL)]
        restored_counts = counts(conn)
        restored_checkpoints = checkpoints(conn)
        restored_positions = _normalised_checkpoints(restored_checkpoints)
        manifest_positions = _normalised_checkpoints(manifest["checkpoints"])
        integrity = conn.execute(INTEGRITY_SQL).fetchone()[0]
        report = verify_report(conn)
    finally:
        conn.close()

    checks: list[Check] = [
        Check("integrity_check", integrity == "ok", f"PRAGMA integrity_check = {integrity}"),
        Check(
            "counts_match_manifest",
            _counts_match(restored_counts, manifest["counts"], allow_schema_growth=True),
            f"{restored_counts} vs manifest {manifest['counts']}",
        ),
        Check(
            "checkpoints_match_manifest",
            restored_positions == manifest_positions,
            f"{len(restored_checkpoints)} checkpoint rows match the manifest"
            if restored_positions == manifest_positions
            else "checkpoint rows differ from the manifest",
        ),
        Check(
            "warehouse_verified",
            bool(report["ok"]),
            "VERIFIED" if report["ok"] else f"FAILED: {', '.join(report['failures'])}",
        ),
        Check(
            "lease_released",
            all(str(row["lease_expires_at"]) <= utcnow_iso() for row in leases),
            f"{expired} lease row(s) expired so the next run can take over",
        ),
    ]
    failed = failures(checks)
    return {
        "ok": not failed,
        "backup_dir": str(backup_dir),
        "database": str(target),
        "replaced_existing": replaced,
        "removed_sidecars": removed_sidecars,
        "schema_version": {"before": before, "after": after},
        "counts": restored_counts,
        "checkpoints": restored_checkpoints,
        "leases": leases,
        "checks": [check.as_dict() for check in checks],
        "failures": [check.name for check in failed],
    }


def _checkpoint_target(path: Path) -> None:
    """Fold the target's WAL into its main file before the sidecars are removed.

    The switch is a rename, so the target's own file is safe until that instant. The
    ``-wal`` is not: removing it discards frames the old database committed but had not
    checkpointed. Checkpointing first makes the main file self-contained, so a crash
    between the removal and the rename costs nothing.
    """
    try:
        conn = db.connect(path)
    except sqlite3.Error:
        return  # unreadable: this database is being replaced anyway
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    except sqlite3.Error:
        pass  # a read-only or damaged file cannot checkpoint; the rename still happens
    finally:
        conn.close()


def _fsync_directory(path: Path) -> None:
    """Make the rename durable. Not available on every platform; best effort."""
    try:
        descriptor = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)

"""Command line interface.

    dip generate --out data/raw --version 1
    dip run      --source-dir data/raw
    dip status
    dip verify
    dip reconcile --source-dir data/raw
    dip backup --out backups/pre-v2
    dip restore --from backups/pre-v2 --db warehouse.db
    dip selftest
    dip quarantine list --entity orders
    dip quarantine replay --entity orders
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sqlite3
import sys

from . import (
    __version__,
    backup,
    checkpoint,
    db,
    load,
    quarantine,
    reconcile,
    repair,
    runlog,
    schema,
    selftest,
    synth,
    verify,
)
from .entities import SPECS
from .pipeline import Pipeline, PipelineConfig


def _common() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--db", default=os.environ.get("DIP_DB", "warehouse.db"), help="SQLite database path")
    parser.add_argument("--pipeline", default=os.environ.get("DIP_PIPELINE", "sales"), help="pipeline name")
    return parser


def count(text: str) -> int:
    """A whole number that SQLite and the clock can both hold."""
    value = int(text)
    if not 0 <= value < 2**63:
        raise argparse.ArgumentTypeError(f"must be between 0 and 2**63-1, got {text}")
    return value


def build_parser() -> argparse.ArgumentParser:
    common = _common()
    parser = argparse.ArgumentParser(
        prog="dip",
        description="Data integration toolkit: extract, transform, validate, load incrementally, recover.",
    )
    parser.add_argument("--version", action="version", version=f"dip {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init", parents=[common], help="create or upgrade the database schema")
    init.set_defaults(func=cmd_init)

    generate = sub.add_parser("generate", parents=[common], help="write deterministic synthetic sources")
    generate.add_argument("--out", default="data/raw", help="output directory for the CSV feeds")
    generate.add_argument("--seed", type=int, default=42)
    generate.add_argument("--customers", type=int, default=120)
    generate.add_argument("--orders", type=int, default=300)
    generate.add_argument("--version", type=int, default=1, choices=(1, 2), help="feed version to emit")
    generate.set_defaults(func=cmd_generate)

    run = sub.add_parser("run", parents=[common], help="run the pipeline")
    run.add_argument("--source-dir", default="data/raw")
    run.add_argument("--batch-size", type=int, default=100)
    run.add_argument("--lookback", type=int, default=0, help="re-read this many seconds behind the watermark")
    run.add_argument("--full", action="store_true", help="ignore the watermark and re-read the whole feed")
    run.add_argument("--max-batches", type=count, default=None, help="stop after N batches per entity")
    run.add_argument("--lease-seconds", type=count, default=runlog.DEFAULT_LEASE_SECONDS)
    run.add_argument("--json", action="store_true")
    run.set_defaults(func=cmd_run)

    status = sub.add_parser("status", parents=[common], help="show checkpoints, runs and table counts")
    status.add_argument("--limit", type=count, default=5)
    status.add_argument("--json", action="store_true")
    status.set_defaults(func=cmd_status)

    verify_cmd = sub.add_parser("verify", parents=[common], help="run warehouse integrity checks")
    verify_cmd.add_argument("--json", action="store_true")
    verify_cmd.set_defaults(func=cmd_verify)

    reconcile_cmd = sub.add_parser(
        "reconcile", parents=[common], help="reconcile the source feed with the warehouse"
    )
    reconcile_cmd.add_argument("--source-dir", default="data/raw")
    reconcile_cmd.add_argument("--json", action="store_true")
    reconcile_cmd.set_defaults(func=cmd_reconcile)

    backup_cmd = sub.add_parser(
        "backup", parents=[common], help="write a verified snapshot of the warehouse"
    )
    backup_cmd.add_argument("--out", required=True, help="directory that receives the snapshot")
    backup_cmd.add_argument("--label", default=None, help="note recorded in the manifest")
    backup_cmd.add_argument("--json", action="store_true")
    backup_cmd.set_defaults(func=cmd_backup)

    restore_cmd = sub.add_parser(
        "restore", parents=[common], help="replace the warehouse with a verified snapshot"
    )
    restore_cmd.add_argument("--from", dest="backup_dir", required=True, metavar="DIR")
    restore_cmd.add_argument(
        "--force", action="store_true", help="replace a database whose pipeline lease is live"
    )
    restore_cmd.add_argument("--json", action="store_true")
    restore_cmd.set_defaults(func=cmd_restore)

    selftest_cmd = sub.add_parser(
        "selftest", help="verify this installation end to end in a throwaway directory"
    )
    selftest_cmd.add_argument("--workdir", default=None, help="keep the artifacts here")
    selftest_cmd.add_argument("--json", action="store_true")
    selftest_cmd.set_defaults(func=cmd_selftest)

    quarantine_cmd = sub.add_parser("quarantine", help="inspect and repair rejected records")
    quarantine_sub = quarantine_cmd.add_subparsers(dest="action", required=True)

    q_list = quarantine_sub.add_parser("list", parents=[common], help="list rejected records")
    q_list.add_argument("--entity", choices=[spec.name for spec in SPECS])
    q_list.add_argument("--status", choices=("open", "replayed", "discarded"), default="open")
    q_list.add_argument("--limit", type=count, default=20)
    q_list.add_argument("--json", action="store_true")
    q_list.set_defaults(func=cmd_quarantine_list)

    q_replay = quarantine_sub.add_parser("replay", parents=[common], help="re-validate and load rejected records")
    q_replay.add_argument("--entity", choices=[spec.name for spec in SPECS])
    q_replay.add_argument("--json", action="store_true")
    q_replay.set_defaults(func=cmd_quarantine_replay)

    q_discard = quarantine_sub.add_parser("discard", parents=[common], help="retire a rejected record")
    q_discard.add_argument("--id", type=count, required=True, dest="quarantine_id")
    q_discard.set_defaults(func=cmd_quarantine_discard)

    q_export = quarantine_sub.add_parser("export", parents=[common], help="export rejected records to CSV")
    q_export.add_argument("--out", default="quarantine.csv")
    q_export.add_argument("--entity", choices=[spec.name for spec in SPECS])
    q_export.set_defaults(func=cmd_quarantine_export)

    reset = sub.add_parser("reset", parents=[common], help="clear checkpoints (disaster recovery)")
    reset.add_argument("--entity", choices=[spec.name for spec in SPECS])
    reset.add_argument("--yes", action="store_true", help="required confirmation")
    reset.set_defaults(func=cmd_reset)

    return parser


def _require_database(path: str) -> bool:
    if os.path.exists(path):
        return True
    print(f"error: database not found: {path}", file=sys.stderr)
    return False


def _connect(args) -> sqlite3.Connection:
    conn = db.connect(args.db)
    schema.init_db(conn)
    return conn


def _print_table(headers: list[str], rows: list[list[object]]) -> None:
    widths = [len(header) for header in headers]
    for row in rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(str(cell)))
    line = "  ".join(header.ljust(widths[index]) for index, header in enumerate(headers))
    print(line)
    print("  ".join("-" * width for width in widths))
    for row in rows:
        print("  ".join(str(cell).ljust(widths[index]) for index, cell in enumerate(row)))


# --------------------------------------------------------------------- commands
def cmd_init(args) -> int:
    conn = _connect(args)
    version = conn.execute("SELECT MAX(version) FROM etl_schema").fetchone()[0]
    print(f"database ready: {args.db} (schema version {version})")
    conn.close()
    return 0


def cmd_generate(args) -> int:
    counts = synth.generate(
        args.out,
        seed=args.seed,
        n_customers=args.customers,
        n_orders=args.orders,
        version=args.version,
    )
    print(f"wrote feed version {args.version} to {args.out}")
    for entity, count in counts.items():
        print(f"  {entity:<10} {count:>5} rows")
    return 0


def cmd_run(args) -> int:
    config = PipelineConfig(
        db_path=args.db,
        source_dir=args.source_dir,
        pipeline=args.pipeline,
        batch_size=args.batch_size,
        lookback_seconds=args.lookback,
        full=args.full,
        max_batches=args.max_batches,
        lease_seconds=args.lease_seconds,
    )
    try:
        with Pipeline(config) as pipeline:
            result = pipeline.run()
    except runlog.PipelineBusy as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except runlog.LeaseLost as exc:
        print(f"error: {exc}", file=sys.stderr)
        print("the run was superseded: only batches committed before the takeover are kept",
              file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(result.as_dict(), indent=2))
        return 0

    stats = result.stats
    print(f"run {result.run_id}  pipeline={result.pipeline}  status={result.status}")
    print(
        f"  extracted {stats.extracted}  loaded {stats.loaded} "
        f"(inserted {stats.inserted}, updated {stats.updated})  "
        f"quarantined {stats.quarantined}  skipped {stats.skipped}  batches {result.batches}"
    )
    for entity, entity_stats in result.entities.items():
        print(
            f"  {entity:<10} scanned {entity_stats['scanned']:>4}  "
            f"extracted {entity_stats['extracted']:>4}  "
            f"loaded {entity_stats['loaded']:>4}  "
            f"quarantined {entity_stats['quarantined']:>3}  "
            f"skipped {entity_stats['skipped']:>4}  "
            f"known-bad {entity_stats['known_bad_skipped']:>3}"
        )
    return 0


def cmd_status(args) -> int:
    if not _require_database(args.db):
        return 1
    conn = _connect(args)
    payload: dict[str, object] = {"database": str(args.db), "pipeline": args.pipeline}

    lease = runlog.lease_status(conn, args.pipeline)
    payload["lease"] = (
        None
        if lease is None
        else {"run_id": lease["run_id"], "expires": lease["lease_expires_at"]}
    )

    checkpoints = []
    for spec in SPECS:
        row = checkpoint.read_row(conn, args.pipeline, spec.name)
        checkpoints.append(
            {
                "entity": spec.name,
                "watermark_ts": row["watermark_ts"] if row else "",
                "watermark_key": row["watermark_key"] if row else "",
                "rows_committed": row["rows_committed"] if row else 0,
                "batches": row["batches"] if row else 0,
                "version": row["version"] if row else 0,
            }
        )
    payload["checkpoints"] = checkpoints

    runs = [
        {
            "run_id": row["run_id"],
            "status": row["status"],
            "mode": row["mode"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "extracted": row["rows_extracted"],
            "loaded": row["rows_loaded"],
            "quarantined": row["rows_quarantined"],
            "skipped": row["rows_skipped"],
            "batches": row["batches"],
            "error": row["error"],
        }
        for row in runlog.recent_runs(conn, args.pipeline, limit=args.limit)
    ]
    payload["runs"] = runs
    payload["quarantine"] = quarantine.counts(conn, args.pipeline)
    payload["tables"] = {spec.name: load.load_count(conn, spec.name) for spec in SPECS}
    payload["batches_total"] = conn.execute(
        "SELECT COUNT(*) FROM etl_batch WHERE pipeline = ?", (args.pipeline,)
    ).fetchone()[0]

    if args.json:
        print(json.dumps(payload, indent=2))
        conn.close()
        return 0

    print(f"database {args.db}  pipeline {args.pipeline}")
    print(f"lease    {payload['lease'] or 'free'}")
    print()
    print("checkpoints")
    _print_table(
        ["entity", "watermark_ts", "watermark_key", "rows", "batches", "version"],
        [
            [
                item["entity"],
                item["watermark_ts"] or "-",
                item["watermark_key"] or "-",
                item["rows_committed"],
                item["batches"],
                item["version"],
            ]
            for item in checkpoints
        ],
    )
    print()
    print(f"recent runs (last {args.limit})")
    _print_table(
        ["run_id", "status", "mode", "started_at", "extracted", "loaded", "quarantined", "skipped"],
        [
            [
                item["run_id"],
                item["status"],
                item["mode"],
                item["started_at"],
                item["extracted"],
                item["loaded"],
                item["quarantined"],
                item["skipped"],
            ]
            for item in runs
        ],
    )
    print()
    print(f"batches applied: {payload['batches_total']}")
    print(f"quarantine: {payload['quarantine'] or 'empty'}")
    print(f"curated rows: {payload['tables']}")
    conn.close()
    return 0


def cmd_verify(args) -> int:
    if not _require_database(args.db):
        return 1
    conn = _connect(args)
    result = verify.report(conn, args.pipeline)
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        for check in result["checks"]:
            mark = "PASS" if check["ok"] else "FAIL"
            print(f"[{mark}] {check['name']:<32} {check['detail']}")
        print()
        print("VERIFIED" if result["ok"] else f"FAILED: {', '.join(result['failures'])}")
    conn.close()
    return 0 if result["ok"] else 1


def cmd_reconcile(args) -> int:
    if not _require_database(args.db):
        return 1
    conn = db.connect(args.db)
    try:
        result = reconcile.reconcile(conn, args.source_dir, args.pipeline)
    finally:
        conn.close()

    if args.json:
        print(json.dumps(result, indent=2))
        return 0 if result["ok"] else 1

    print(f"source {args.source_dir}  pipeline {args.pipeline}")
    _print_table(
        ["entity", "source", "keys", "landing", "curated", "quarantine", "backlog"],
        [
            [
                entity,
                facts["source_rows"],
                facts["source_keys"],
                facts["landing_rows"],
                facts["curated_rows"],
                facts["quarantined_keys"],
                facts["backlog_rows"],
            ]
            for entity, facts in result["entities"].items()
        ],
    )
    print()
    for check in result["checks"]:
        mark = "PASS" if check["ok"] else "FAIL"
        print(f"[{mark}] {check['name']:<34} {check['detail']}")
    print()
    print(
        "RECONCILED"
        if result["ok"]
        else f"MISMATCH: {', '.join(result['failures'])}"
    )
    return 0 if result["ok"] else 1


def cmd_backup(args) -> int:
    if not _require_database(args.db):
        return 1
    try:
        manifest = backup.create(args.db, args.out, label=args.label)
    except backup.BackupError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(manifest, indent=2))
        return 0

    print(f"snapshot {args.out}  ({manifest['label'] or 'unlabelled'})")
    print(f"  sha256  {manifest['database']['sha256']}")
    print(f"  size    {manifest['database']['size']} bytes")
    print(f"  schema  version {manifest['schema_version']}")
    print(f"  counts  {manifest['counts']}")
    print(
        f"  verify  {'VERIFIED' if manifest['verify_ok'] else 'FAILED: ' + ', '.join(manifest['verify_failures'])}"
    )
    return 0 if manifest["verify_ok"] else 1


def cmd_restore(args) -> int:
    try:
        result = backup.restore(args.backup_dir, args.db, force=args.force)
    except backup.RestoreBlocked as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except backup.BackupError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3

    if args.json:
        print(json.dumps(result, indent=2))
        return 0 if result["ok"] else 1

    print(f"restored {args.db} from {args.backup_dir}")
    print(f"  replaced existing database: {result['replaced_existing']}")
    print(f"  stale sidecars removed:     {result['removed_sidecars'] or 'none'}")
    print(f"  counts                      {result['counts']}")
    for check in result["checks"]:
        mark = "PASS" if check["ok"] else "FAIL"
        print(f"  [{mark}] {check['name']:<26} {check['detail']}")
    print()
    print("RESTORED" if result["ok"] else f"FAILED: {', '.join(result['failures'])}")
    return 0 if result["ok"] else 1


def cmd_selftest(args) -> int:
    result = selftest.run(workdir=args.workdir)
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(selftest.report_text(result))
    return 0 if result["ok"] else 1


def cmd_quarantine_list(args) -> int:
    if not _require_database(args.db):
        return 1
    conn = _connect(args)
    entries = quarantine.all_entries(conn, args.pipeline, args.status, args.limit, args.entity)
    if args.json:
        print(
            json.dumps(
                [
                    {
                        "quarantine_id": entry.quarantine_id,
                        "entity": entry.entity,
                        "natural_key": entry.natural_key,
                        "error_codes": entry.error_codes,
                        "attempts": entry.attempts,
                        "status": entry.status,
                        "source_file": entry.source_file,
                        "source_row": entry.source_row,
                        "payload": entry.payload,
                    }
                    for entry in entries
                ],
                indent=2,
            )
        )
        conn.close()
        return 0
    if not entries:
        print("no matching quarantine records")
        conn.close()
        return 0
    _print_table(
        ["id", "entity", "key", "errors", "attempts", "source", "row"],
        [
            [
                entry.quarantine_id,
                entry.entity,
                entry.natural_key or "-",
                ",".join(entry.error_codes),
                entry.attempts,
                entry.source_file or "-",
                entry.source_row if entry.source_row is not None else "-",
            ]
            for entry in entries
        ],
    )
    print()
    print(f"{len(entries)} record(s). Repair with: dip quarantine replay --entity <entity>")
    conn.close()
    return 0


def cmd_quarantine_replay(args) -> int:
    if not _require_database(args.db):
        return 1
    conn = _connect(args)
    try:
        summary = repair.replay(conn, args.pipeline, args.entity)
    except runlog.PipelineBusy as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except runlog.LeaseLost as exc:
        print(f"error: {exc}", file=sys.stderr)
        print("the replay was superseded: only batches committed before the takeover are kept",
              file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        for entity, counts in summary.items():
            print(
                f"{entity:<10} candidates {counts['candidates']:>3}  "
                f"replayed {counts['replayed']:>3}  still rejected {counts['still_rejected']:>3}"
            )
    conn.close()
    return 0


def cmd_quarantine_discard(args) -> int:
    if not _require_database(args.db):
        return 1
    conn = _connect(args)
    ok = repair.discard(conn, args.pipeline, args.quarantine_id)
    print(
        f"quarantine {args.quarantine_id} discarded"
        if ok
        else f"quarantine {args.quarantine_id} not found for pipeline {args.pipeline}"
    )
    conn.close()
    return 0 if ok else 1


def cmd_quarantine_export(args) -> int:
    if not _require_database(args.db):
        return 1
    if db.is_database_file(args.out, args.db):
        print(f"error: refusing to write {args.out}: it is the database itself", file=sys.stderr)
        return 1
    conn = _connect(args)
    exported = repair.export_csv(conn, args.pipeline, args.out, args.entity)
    print(f"exported {exported} record(s) to {args.out}")
    conn.close()
    return 0


def cmd_reset(args) -> int:
    if not args.yes:
        print("refusing to clear checkpoints without --yes", file=sys.stderr)
        return 2
    if not _require_database(args.db):
        return 1
    conn = _connect(args)
    with db.transaction(conn):
        cleared = checkpoint.reset(conn, args.pipeline, args.entity)
    print(f"cleared {cleared} checkpoint row(s) for pipeline {args.pipeline}")
    print("the batch ledger still prevents already-applied batches from being applied twice")
    conn.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except (OSError, ValueError, OverflowError, csv.Error, sqlite3.DatabaseError) as exc:
        # Bad input or an unusable file: one line, not a traceback.
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

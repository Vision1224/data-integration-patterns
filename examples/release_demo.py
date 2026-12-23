#!/usr/bin/env python3
"""Release demonstration: every claim the release makes, with the evidence.

    python examples/release_demo.py                 # writes .demo/release
    python examples/release_demo.py --json          # machine-readable summary
    python examples/release_demo.py --workdir /tmp/r

The run is reproducible: one seed, one batch size, one fixed clock in the generator.
Every stage is asserted, not narrated, and the process exits ``1`` if any assertion
fails. ``evidence.json`` in the work directory holds the numbers that were observed.

Order of events, chosen so each mechanism is exercised rather than mentioned:

 1 feed v1 written from the seeded generator
 2 the pipeline is killed with SIGKILL mid-batch (a real signal, no cleanup)
 3 a normal run recovers the partial batch and completes the load
 4 a second run finds nothing to do
 5 the warehouse is verified and reconciled against the feed
 6 a verified snapshot is taken
 7 feed v2 is delivered, killed mid-delta, recovered, and replayed
 8 the snapshot is restored into a second database
 9 the restored copy resumes the v2 delta and converges with the live warehouse
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if SRC.is_dir() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from dip import (  # noqa: E402
    __version__,
    backup,
    checkpoint,
    db,
    extract,
    quarantine,
    reconcile,
    repair,
    synth,
    verify,
)
from dip.entities import SPECS  # noqa: E402
from dip.pipeline import Pipeline, PipelineConfig  # noqa: E402

STATE_SQL = (
    "SELECT (SELECT COUNT(*) FROM customers) AS customers, "
    "(SELECT COUNT(*) FROM orders) AS orders, "
    "(SELECT COUNT(*) FROM etl_batch) AS batches, "
    "(SELECT COUNT(*) FROM etl_landing) AS landing, "
    "(SELECT COUNT(*) FROM etl_quarantine WHERE status = 'open') AS open_quarantine"
)

DUPLICATES_SQL = {
    "customers": "SELECT COUNT(*) FROM (SELECT customer_id FROM customers "
                 "GROUP BY customer_id HAVING COUNT(*) > 1)",
    "orders": "SELECT COUNT(*) FROM (SELECT order_id FROM orders "
              "GROUP BY order_id HAVING COUNT(*) > 1)",
}

CHECKPOINT_SQL = (
    "SELECT entity, watermark_ts, watermark_key FROM etl_checkpoint ORDER BY entity"
)


class Evidence:
    """Collected assertions, grouped by stage."""

    def __init__(self) -> None:
        self.stages: list[dict[str, object]] = []
        self.current: dict[str, object] | None = None

    def stage(self, name: str, description: str) -> None:
        self.current = {"name": name, "description": description, "checks": [], "facts": {}}
        self.stages.append(self.current)
        print(f"\n{len(self.stages)}. {name} - {description}")

    def check(self, name: str, ok: bool, detail: str) -> bool:
        assert self.current is not None
        self.current["checks"].append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"   [{'PASS' if ok else 'FAIL'}] {name:<26} {detail}")
        return ok

    def fact(self, name: str, value: object) -> None:
        assert self.current is not None
        self.current["facts"][name] = value

    @property
    def ok(self) -> bool:
        return all(check["ok"] for stage in self.stages for check in stage["checks"])

    @property
    def failures(self) -> list[str]:
        return [
            f"{stage['name']}/{check['name']}"
            for stage in self.stages
            for check in stage["checks"]
            if not check["ok"]
        ]


def child_env() -> dict[str, str]:
    """Environment for ``python -m dip.chaos``: the source tree if there is one."""
    env = os.environ.copy()
    if SRC.is_dir():
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{SRC}{os.pathsep}{existing}" if existing else str(SRC)
    return env


def crash(db_path: Path, feed: Path, entity: str, batch: int, batch_size: int) -> int:
    completed = subprocess.run(
        [
            sys.executable, "-m", "dip.chaos",
            "--db", str(db_path),
            "--source-dir", str(feed),
            "--entity", entity,
            "--batch", str(batch),
            "--batch-size", str(batch_size),
            "--point", "mid-write",
        ],
        capture_output=True,
        text=True,
        timeout=180,
        env=child_env(),
    )
    if completed.returncode == 0:  # pragma: no cover - would be a demo failure
        print(f"   chaos run finished without being killed: {completed.stdout.strip()}")
    return completed.returncode


def run_pipeline(db_path: Path, feed: Path, batch_size: int) -> dict[str, object]:
    config = PipelineConfig(db_path=db_path, source_dir=feed, batch_size=batch_size)
    with Pipeline(config) as pipeline:
        result = pipeline.run()
    return {
        "run_id": result.run_id,
        "status": result.status,
        "batches": result.batches,
        "extracted": result.stats.extracted,
        "loaded": result.stats.loaded,
        "quarantined": result.stats.quarantined,
        "skipped": result.stats.skipped,
    }


def connect(db_path: Path):
    return db.connect(db_path)


def state(db_path: Path) -> dict[str, int]:
    conn = connect(db_path)
    try:
        row = conn.execute(STATE_SQL).fetchone()
        return {key: int(row[key]) for key in row.keys()}
    finally:
        conn.close()


def checkpoints(db_path: Path) -> dict[str, str]:
    conn = connect(db_path)
    try:
        return {
            row["entity"]: f"{row['watermark_ts']}@{row['watermark_key']}"
            for row in conn.execute(CHECKPOINT_SQL)
        }
    finally:
        conn.close()


def duplicate_keys(db_path: Path) -> dict[str, int]:
    conn = connect(db_path)
    try:
        return {
            entity: int(conn.execute(DUPLICATES_SQL[entity]).fetchone()[0])
            for entity in DUPLICATES_SQL
        }
    finally:
        conn.close()


def pending_rows(db_path: Path, feed: Path, pipeline: str = "sales") -> int:
    """Rows this database still has to process: the pipeline's own selection, applied."""
    conn = connect(db_path)
    try:
        total = 0
        for spec in SPECS:
            watermark = checkpoint.read(conn, pipeline, spec.name)
            known_bad = quarantine.known_bad_hashes(conn, pipeline, spec.name)
            total += extract.extract(spec, feed, watermark=watermark, known_bad=known_bad).extracted
        return total
    finally:
        conn.close()


def verified(db_path: Path) -> dict[str, object]:
    conn = connect(db_path)
    try:
        return verify.report(conn)
    finally:
        conn.close()


def reconciled(db_path: Path, feed: Path) -> dict[str, object]:
    conn = connect(db_path)
    try:
        return reconcile.reconcile(conn, feed)
    finally:
        conn.close()


def ledger_matches_curated(db_path: Path) -> tuple[bool, str]:
    conn = connect(db_path)
    try:
        row = conn.execute(
            "SELECT COALESCE(SUM(loaded), 0) AS loaded, COALESCE(SUM(row_count), 0) AS seen "
            "FROM etl_batch"
        ).fetchone()
        curated = conn.execute(
            "SELECT (SELECT COUNT(*) FROM customers) + (SELECT COUNT(*) FROM orders) AS n"
        ).fetchone()["n"]
    finally:
        conn.close()
    return curated <= int(row["loaded"]), f"{curated} curated rows vs {row['loaded']} loaded"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workdir", default=str(ROOT / ".demo" / "release"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--json", action="store_true", help="print the evidence as JSON")
    args = parser.parse_args(argv)

    started = time.monotonic()
    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True)
    feed_v1 = workdir / "feed-v1"
    feed_v2 = workdir / "feed-v2"
    live_feed = workdir / "raw"
    live_db = workdir / "warehouse.db"
    restored_db = workdir / "restored.db"
    snapshot = workdir / "snapshot"

    print(f"dip {__version__} release demonstration  seed={args.seed} batch={args.batch_size}")
    print(f"work directory: {workdir}")
    evidence = Evidence()

    evidence.stage("feed v1", "seeded synthetic source, written twice for determinism")
    counts = synth.generate(feed_v1, seed=args.seed, version=1)
    mirror = workdir / "feed-v1-mirror"
    synth.generate(mirror, seed=args.seed, version=1)
    identical = all(
        (feed_v1 / name).read_bytes() == (mirror / name).read_bytes()
        for name in ("crm_customers.csv", "web_orders.csv")
    )
    shutil.copytree(feed_v1, live_feed)
    evidence.fact("feed", counts)
    evidence.check(
        "deterministic",
        identical,
        f"seed {args.seed}: {counts['customers']} customer rows, {counts['orders']} order rows, byte-identical",
    )

    evidence.stage("SIGKILL mid-batch", "hard kill with the batch written but not committed")
    exit_code = crash(live_db, live_feed, "orders", 2, args.batch_size)
    after_crash = state(live_db)
    evidence.fact("killed_at", "orders batch 2, mid-write")
    evidence.fact("exit_code", exit_code)
    evidence.fact("state_after_crash", after_crash)
    evidence.check(
        "process_was_killed",
        exit_code < 0 or exit_code == 137,
        f"exit code {exit_code} ({'signal ' + str(-exit_code) if exit_code < 0 else 'forced exit'})",
    )
    ok, detail = ledger_matches_curated(live_db)
    evidence.check("no_partial_batch", ok, detail)
    evidence.check(
        "committed_work_is_recorded",
        after_crash["batches"] > 0 and after_crash["landing"] > 0,
        f"{after_crash['batches']} batches, {after_crash['landing']} landing rows survived",
    )
    evidence.check(
        "no_duplicate_keys_after_crash",
        not any(duplicate_keys(live_db).values()),
        f"duplicate keys: {duplicate_keys(live_db)}",
    )

    evidence.stage("recovery run", "a new process resumes from the checkpoint")
    recovered = run_pipeline(live_db, live_feed, args.batch_size)
    evidence.fact("recovery_run", recovered)
    evidence.check(
        "recovery_loaded_rows",
        recovered["loaded"] > 0 and recovered["status"] == "succeeded",
        f"loaded {recovered['loaded']}, quarantined {recovered['quarantined']}, "
        f"skipped {recovered['skipped']}, status {recovered['status']}",
    )
    settled = state(live_db)
    evidence.fact("state_after_recovery", settled)
    evidence.check(
        "state_complete",
        settled["customers"] == 116 and settled["orders"] == 294,
        f"customers {settled['customers']}, orders {settled['orders']}, "
        f"open quarantine {settled['open_quarantine']}",
    )
    evidence.check(
        "checkpoint_advanced",
        len(checkpoints(live_db)) == 2,
        f"checkpoints {checkpoints(live_db)}",
    )

    evidence.stage("repeated execution", "the same feed, delivered again")
    repeated = run_pipeline(live_db, live_feed, args.batch_size)
    evidence.fact("repeat_run", repeated)
    evidence.check(
        "nothing_extracted",
        repeated["extracted"] == 0,
        f"extracted {repeated['extracted']}, batches {repeated['batches']}",
    )
    evidence.check(
        "state_unchanged",
        state(live_db) == settled,
        f"warehouse unchanged: {state(live_db) == settled}",
    )

    evidence.stage("verification and reconciliation", "internal consistency, then the source")
    report = verified(live_db)
    evidence.check(
        "warehouse_verified",
        report["ok"],
        "VERIFIED" if report["ok"] else f"FAILED: {', '.join(report['failures'])}",
    )
    source_check = reconciled(live_db, feed_v1)
    evidence.fact("reconciliation", source_check["entities"])
    evidence.check(
        "source_reconciled",
        source_check["ok"],
        "RECONCILED" if source_check["ok"] else f"MISMATCH: {', '.join(source_check['failures'])}",
    )

    evidence.stage("snapshot", "verified backup of the completed v1 warehouse")
    manifest = backup.create(live_db, snapshot, label="release demo after v1")
    evidence.fact("snapshot", {
        "sha256": manifest["database"]["sha256"],
        "size": manifest["database"]["size"],
        "counts": manifest["counts"],
        "checkpoints": manifest["checkpoints"],
    })
    evidence.check(
        "snapshot_verified",
        bool(manifest["verify_ok"]) and manifest["integrity"]["integrity_check"] == "ok",
        f"sha256 {str(manifest['database']['sha256'])[:16]}..., {manifest['counts']['customers']} "
        f"customers, {manifest['counts']['orders']} orders",
    )

    evidence.stage("feed v2", "incremental delivery, killed mid-delta and recovered")
    new_counts = synth.generate(feed_v2, seed=args.seed, version=2)
    shutil.rmtree(live_feed)
    shutil.copytree(feed_v2, live_feed)
    evidence.fact("feed_v2", new_counts)
    delta_exit = crash(live_db, live_feed, "orders", 1, args.batch_size)
    evidence.fact("delta_crash_exit_code", delta_exit)
    partial = state(live_db)
    evidence.check(
        "delta_was_interrupted",
        delta_exit < 0 or delta_exit == 137,
        f"killed again mid-delta, exit code {delta_exit}, state {partial}",
    )
    expected_delta = pending_rows(live_db, live_feed)
    delta = run_pipeline(live_db, live_feed, args.batch_size)
    evidence.fact("delta_run", delta)
    evidence.check(
        "delta_is_incremental",
        delta["extracted"] == expected_delta
        and 0 < expected_delta < new_counts["customers"] + new_counts["orders"],
        f"extracted {delta['extracted']} of {new_counts['customers'] + new_counts['orders']} "
        f"source rows: exactly what the checkpoint left pending",
    )
    evidence.check(
        "no_duplicate_keys_after_delta",
        not any(duplicate_keys(live_db).values()),
        f"duplicate keys: {duplicate_keys(live_db)}",
    )
    repair_summary = {}
    conn = connect(live_db)
    try:
        repair_summary = repair.replay(conn, "sales")
    finally:
        conn.close()
    evidence.fact("replay", repair_summary)
    evidence.check(
        "quarantine_replayed",
        repair_summary["orders"]["replayed"] >= 1,
        f"order records promoted from quarantine: {repair_summary['orders']['replayed']}",
    )
    delta_report = verified(live_db)
    delta_source = reconciled(live_db, feed_v2)
    evidence.check(
        "delta_verified",
        delta_report["ok"] and delta_source["ok"],
        f"verify {'VERIFIED' if delta_report['ok'] else delta_report['failures']}, "
        f"reconcile {'RECONCILED' if delta_source['ok'] else delta_source['failures']}",
    )
    final_state = state(live_db)
    evidence.fact("state_final", final_state)

    evidence.stage("restore", "the v1 snapshot restored into a second database")
    restored = backup.restore(snapshot, restored_db)
    evidence.fact("restore", {
        "counts": restored["counts"],
        "checkpoints": restored["checkpoints"],
        "removed_sidecars": restored["removed_sidecars"],
    })
    evidence.check(
        "restore_verified",
        restored["ok"],
        f"counts {restored['counts']} match the manifest, warehouse VERIFIED",
    )
    restored_v1 = reconciled(restored_db, feed_v1)
    evidence.check(
        "restored_copy_matches_v1",
        restored_v1["ok"] and state(restored_db) == settled,
        "restored copy reconciles with feed v1 and equals the pre-v2 warehouse",
    )

    evidence.stage("restart from the restore", "the restored copy resumes the v2 delta")
    expected_resume = pending_rows(restored_db, live_feed)
    resumed = run_pipeline(restored_db, live_feed, args.batch_size)
    evidence.fact("resume_run", resumed)
    conn = connect(restored_db)
    try:
        resumed_replay = repair.replay(conn, "sales")
    finally:
        conn.close()
    evidence.fact("resume_replay", resumed_replay)
    evidence.check(
        "resume_started_at_the_snapshot_checkpoint",
        resumed["extracted"] == expected_resume and expected_resume > expected_delta,
        f"extracted {resumed['extracted']} rows from the v1 checkpoint "
        f"(the live warehouse had only {expected_delta} left after its crash)",
    )
    evidence.check(
        "restored_copy_converged",
        state(restored_db) == final_state and not any(duplicate_keys(restored_db).values()),
        f"state {state(restored_db)} equals the live warehouse {final_state}",
    )
    resume_report = verified(restored_db)
    resume_source = reconciled(restored_db, feed_v2)
    evidence.check(
        "restored_copy_verified",
        resume_report["ok"] and resume_source["ok"],
        f"verify {'VERIFIED' if resume_report['ok'] else resume_report['failures']}, "
        f"reconcile {'RECONCILED' if resume_source['ok'] else resume_source['failures']}",
    )

    duration = round(time.monotonic() - started, 3)
    evidence_text = {
        "format": "dip-release-demo/1",
        "dip_version": __version__,
        "seed": args.seed,
        "batch_size": args.batch_size,
        "ok": evidence.ok,
        "failures": evidence.failures,
        "duration_seconds": duration,
        "stages": evidence.stages,
    }
    (workdir / "evidence.json").write_text(
        json.dumps(evidence_text, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    if args.json:
        print(json.dumps(evidence_text, indent=2))
    else:
        print(f"\n{'DEMONSTRATION PASSED' if evidence.ok else 'DEMONSTRATION FAILED'}: "
              f"{sum(len(stage['checks']) for stage in evidence.stages)} checks in {duration}s")
        if not evidence.ok:
            print(f"  failures: {', '.join(evidence.failures)}")
        print(f"  evidence: {workdir / 'evidence.json'}")
    return 0 if evidence.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())

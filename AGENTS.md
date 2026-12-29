# AGENTS.md

Repository knowledge for future sessions. Keep it short and factual.

## What this repository is

A dependency-free Python + SQLite ETL toolkit (`src/dip`) with a CLI (`dip`), four
runnable examples, a chaos script and a deterministic test suite. See `README.md`.

## Commands

```bash
export PYTHONPATH=src          # or: pip install -e ".[dev]"
python -m dip generate --out data/raw --version 1
python -m dip run --db warehouse.db --source-dir data/raw --batch-size 50
python -m dip status
python -m dip verify           # internal consistency, exit 1 on any failed check
python -m dip reconcile --db warehouse.db --source-dir data/raw   # source agreement
python -m dip backup --db warehouse.db --out backups/pre-v2
python -m dip restore --db restored.db --from backups/pre-v2
python -m dip selftest         # installation check, ~1s, no network
python -m pytest               # full suite, ~12s
python examples/release_demo.py      # SIGKILL, recovery, backup, restore, resume
python examples/crash_recovery.py
python -m dip.chaos --db warehouse.db --source-dir data/raw --entity orders --batch 2
```

## Conventions that matter

* **No SQL is ever assembled at run time.** Values are bound parameters; identifiers come
  from `src/dip/entities.py` or a literal dict. `tests/test_security.py` enforces this
  with an `ast` walk - a new `execute(f"...")` will fail the suite.
* **The library never spawns a process.** `import subprocess` / `os.system` in `src/dip`
  fails `test_the_library_does_not_shell_out`. Demos and tests may spawn; the package may
  not. That is why `dip selftest` proves installation, restart and restore, while the
  hard-kill evidence lives in `examples/release_demo.py` and `tests/test_recovery.py`.
* **One transaction per batch.** Data, ledger, checkpoint and run counters commit
  together (`pipeline._process_batch`). Do not move any of those writes outside it: the
  recovery guarantees in `docs/architecture.md` depend on that boundary.
* **`batch_id` is content-addressed.** Changing the hash inputs invalidates existing
  ledgers; treat it as a schema change.
* **Determinism.** `synth.py` must stay seeded and clock-free. Tests assert exact counts
  (116 customers, 294 orders loaded from feed v1), so a change to the generator or the
  rules means updating those numbers in `tests/test_pipeline.py`, `tests/test_cli.py`,
  `tests/test_selftest.py` and `examples/release_demo.py`.
* **Verification is independent.** `verify.py` must not import the loader's logic beyond
  `batch_checksum`, otherwise a write-path bug hides itself.
* **Reconciliation shares the rules, not the writer.** `reconcile.py` may use `extract`
  (the source reader), `transform` and `validate`; it must never import `pipeline` or
  `load`. `projection_hash` must equal `load.record_hash` - a test pins them together.
* **`reconcile` and `backup` are read-only.** Neither takes the lease, writes a row nor
  advances a checkpoint, so both can run beside a live pipeline. `tests/test_reconcile.py`
  and `tests/test_backup.py` assert it.
* **A restore is offline and refuses first.** Live lease without `--force`, missing
  manifest, checksum mismatch, counts mismatch, newer schema: all refusals, all before the
  target is touched.
* Docstrings explain *why*; the code shows *what*.

## Layout

```
src/dip/       library (extract, transform, validate, load, quarantine, repair,
               checkpoint, runlog, pipeline, verify, reconcile, backup, selftest,
               chaos, synth, cli)
tests/         pytest suite; conftest.Warehouse is the harness
examples/      quickstart, incremental_and_repair, crash_recovery, release_demo
scripts/       crash_worker.py - wrapper around `python -m dip.chaos`
docs/          architecture, patterns, operations, release
```

## Gotchas

* `sqlite3` runs with `isolation_level=None`; `db.transaction()` owns `BEGIN`/`COMMIT`
  and raises on nesting.
* Canonical timestamps are fixed-width `YYYY-MM-DDTHH:MM:SS.ffffffZ`; the fraction is
  always present so plain string order is chronological order. `schema.SCHEMA_VERSION`
  is 3, and opening a pre-v3 database widens legacy `...SSZ` values and recomputes the
  curated `content_hash` (which covers those timestamps). Do not drop the fraction again.
* `RawRow.source_row` is the physical line where a CSV record starts, tracked from the
  lines the reader pulls. A quoted multiline field, an unterminated quote or extra
  fields must not shift later rows.
* `repair.export_csv` has no row cap and prefixes formula-shaped cells (and
  `payload_json` string values) with one apostrophe, including fullwidth prefixes and a
  formula hidden behind leading invisible characters; strip one leading apostrophe to
  read the export back.
* `reconcile` compares the newest version of each key *in the feed* with the warehouse,
  not the newest landed version, so a watermark-skipped update fails reconciliation.
* `etl_landing` has a foreign key to `etl_batch`, so the ledger row is inserted first and
  its counters are finalised later in the same transaction.
* `orders` has a foreign key to `customers`; `PRAGMA foreign_keys = ON` is set in
  `db.connect`. Tests that deliberately corrupt data disable it first.
* `etl_run` counters are incremented per batch, so an aborted run still reports the work
  it committed.
* Success paths must finalise with `runlog.close_run`, never with `finish_run` alone:
  `finish_run` returns `False` on a takeover, and ignoring that value turns a superseded
  run into a reported success and an exit code of 0.
* Every write transaction must start with `runlog.assert_lease(conn, handle)`. It renews
  the lease and proves ownership with the fencing token in one statement; skipping it
  reintroduces the stale-writer bug (see `tests/test_lease.py`).
* The lease defaults to 300s. `dip.chaos` defaults to 0s to model a restart after the
  TTL, which is why recovery tests do not sleep.
* A backup is written with journal mode `DELETE`, so the artifact is one file. Opening a
  target database for the lease check can create or clear `-shm`/`-wal`; `restore` removes
  both before renaming the snapshot into place, and reports what it removed.
* `restore` expires the snapshot's lease row instead of deleting it: deleting would drop
  the fence counter and let an old writer match nothing but reset the sequence.
* `db.connect` creates the database if it is missing. `reconcile`, `backup` and `restore`
  therefore check for the file first rather than silently creating an empty warehouse.
* `python -m dip.chaos` needs the package importable: set `PYTHONPATH=src` in a checkout.
  `scripts/crash_worker.py` and the demos do that for you.

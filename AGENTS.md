# AGENTS.md

Repository knowledge for future sessions. Keep it short and factual.

## What this repository is

A dependency-free Python + SQLite ETL toolkit (`src/dip`) with a CLI (`dip`), three
runnable examples, a chaos script and a deterministic test suite. See `README.md`.

## Commands

```bash
export PYTHONPATH=src          # or: pip install -e ".[dev]"
python -m dip generate --out data/raw --version 1
python -m dip run --db warehouse.db --source-dir data/raw --batch-size 50
python -m dip status
python -m dip verify           # exit 1 on any failed check
python -m pytest               # 163 tests, ~7s
python examples/crash_recovery.py
```

## Conventions that matter

* **No SQL is ever assembled at run time.** Values are bound parameters; identifiers come
  from `src/dip/entities.py` or a literal dict. `tests/test_security.py` enforces this
  with an `ast` walk - a new `execute(f"...")` will fail the suite.
* **One transaction per batch.** Data, ledger, checkpoint and run counters commit
  together (`pipeline._process_batch`). Do not move any of those writes outside it: the
  recovery guarantees in `docs/architecture.md` depend on that boundary.
* **`batch_id` is content-addressed.** Changing the hash inputs invalidates existing
  ledgers; treat it as a schema change.
* **Determinism.** `synth.py` must stay seeded and clock-free. Tests assert exact counts
  (116 customers, 294 orders loaded from feed v1), so a change to the generator or the
  rules means updating those numbers in `tests/test_pipeline.py` and `tests/test_cli.py`.
* **Verification is independent.** `verify.py` must not import the loader's logic beyond
  `batch_checksum`, otherwise a write-path bug hides itself.
* Docstrings explain *why*; the code shows *what*.

## Layout

```
src/dip/       library (extract, transform, validate, load, quarantine, repair,
               checkpoint, runlog, pipeline, verify, synth, cli)
tests/         pytest suite; conftest.Warehouse is the harness
examples/      quickstart, incremental_and_repair, crash_recovery
scripts/       crash_worker.py - SIGKILL a run at a chosen point
docs/          architecture, patterns, operations
```

## Gotchas

* `sqlite3` runs with `isolation_level=None`; `db.transaction()` owns `BEGIN`/`COMMIT`
  and raises on nesting.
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
* The lease defaults to 300s. `scripts/crash_worker.py` uses 0s to model a restart after
  the TTL, which is why recovery tests do not sleep.

# data-integration-patterns

A small, complete ETL toolkit in Python and SQLite. It extracts from CSV feeds,
transforms and validates each record, loads incrementally, quarantines what it cannot
accept, and recovers correctly when a process dies in the middle of a batch.

It also carries the checks a release needs: a reconciliation between the source and the
warehouse, a verified snapshot and restore, an installation self-test, and a
demonstration that kills a real process and then proves recovery worked.

There are no services to run and no dependencies beyond the standard library. The
whole pipeline is one database file plus a directory of CSV files.

```
$ python -m dip generate --out data/raw --version 1
$ python -m dip run --source-dir data/raw --batch-size 50
run run-20260105T090000Z-3f9ac1b2  pipeline=sales  status=succeeded
  extracted 422  loaded 410 (inserted 410, updated 0)  quarantined 10  skipped 2  batches 10
  customers  scanned  121  extracted  121  loaded  116  quarantined   4  skipped    1  known-bad   0
  orders     scanned  301  extracted  301  loaded  294  quarantined   6  skipped    1  known-bad   0

$ python -m dip verify
[PASS] sqlite_integrity                 PRAGMA integrity_check = ok
[PASS] landing_accounted_customers      customers: landing rows 121 == ledger row_count 121
...
VERIFIED
```

## What it demonstrates

| Requirement | Where it lives | Proof |
| --- | --- | --- |
| Extraction | `src/dip/extract.py` | `tests/test_extract.py` |
| Transformation | `src/dip/transform.py` | `tests/test_transform.py` |
| Validation | `src/dip/validate.py` | `tests/test_validate.py` |
| Incremental loading | `src/dip/extract.py`, `src/dip/checkpoint.py` | `tests/test_pipeline.py::test_incremental_run_picks_up_only_the_delta` |
| Parameterised queries | every module that touches SQL | `tests/test_security.py` (AST check + hostile payloads) |
| Duplicate prevention | `src/dip/load.py`, `src/dip/pipeline.py` | `tests/test_pipeline.py::test_repeated_execution_never_duplicates` |
| Atomic checkpoints | `src/dip/pipeline.py` (`_process_batch`) | `tests/test_pipeline.py::test_a_failed_batch_rolls_back_completely` |
| Rejected-record quarantine | `src/dip/quarantine.py`, `src/dip/repair.py` | `tests/test_pipeline.py::test_quarantine_replay_loads_a_record_once_its_parent_arrives` |
| Failure recovery | `src/dip/runlog.py`, `src/dip/chaos.py` | `tests/test_recovery.py` (real `SIGKILL`) |
| Synthetic datasets | `src/dip/synth.py` | byte-identical output for a fixed seed |
| Source reconciliation | `src/dip/reconcile.py` | `tests/test_reconcile.py` (a tampered value fails here and passes `verify`) |
| Verified backup and restore | `src/dip/backup.py` | `tests/test_backup.py` (tampered artifact, live lease, stale WAL) |
| Installation self-test | `src/dip/selftest.py` | `tests/test_selftest.py` |
| Release demonstration | `examples/release_demo.py` | `tests/test_release_demo.py` (real `SIGKILL`, restore, resume) |

## Install and run

Requires Python 3.11 or newer. No third-party runtime dependencies.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"        # optional: installs the `dip` console script and pytest
```

Or run straight from the source tree with no install at all:

```bash
export PYTHONPATH=src
python -m dip generate --out data/raw --version 1
python -m dip run --db warehouse.db --source-dir data/raw
python -m dip status
python -m dip verify
python -m dip reconcile --source-dir data/raw
```

To check an installation - from a checkout or from a wheel - run the self-test. It
builds a throwaway warehouse, verifies it, reconciles it, snapshots it, restores it and
resumes from the restored copy:

```bash
dip selftest                  # 12 checks, no network, ~1 second
```

## The five-minute tour

```bash
# 1. create a deterministic synthetic feed (121 customer rows, 301 order rows)
python -m dip generate --out data/raw --version 1

# 2. load it. 10 rows are rejected and quarantined, 2 duplicates are collapsed
python -m dip run --db warehouse.db --source-dir data/raw --batch-size 50

# 3. run it again. Nothing is extracted: the watermark covers everything
python -m dip run --db warehouse.db --source-dir data/raw

# 4. deliver version 2 of the feed and load only the delta
python -m dip generate --out data/raw --version 2
python -m dip run --db warehouse.db --source-dir data/raw

# 5. the customer that was missing has arrived: replay the quarantine
python -m dip quarantine replay --db warehouse.db --entity orders

# 6. prove the warehouse is consistent, and that it agrees with the source
python -m dip verify --db warehouse.db
python -m dip reconcile --db warehouse.db --source-dir data/raw

# 7. take a verified snapshot, then restore it somewhere else
python -m dip backup --db warehouse.db --out backups/after-v2
python -m dip restore --db restored.db --from backups/after-v2
python -m dip verify --db restored.db
```

## Command reference

| Command | Purpose |
| --- | --- |
| `dip init` | create or upgrade the schema |
| `dip generate --out DIR --version {1,2} [--seed N]` | write deterministic synthetic feeds |
| `dip run --source-dir DIR [--batch-size N] [--lookback S] [--full] [--max-batches N] [--json]` | run the pipeline |
| `dip status [--json]` | checkpoints, recent runs, quarantine counts, table counts |
| `dip verify [--json]` | run every integrity check; exit code 1 on failure |
| `dip quarantine list [--entity E] [--status S] [--json]` | inspect rejected records |
| `dip quarantine replay [--entity E]` | re-validate rejected records and load the ones that now pass |
| `dip quarantine discard --id N` | retire a record permanently |
| `dip quarantine export --out FILE` | export rejected records to CSV |
| `dip reset [--entity E] --yes` | clear checkpoints (disaster recovery) |
| `dip reconcile --source-dir DIR [--json]` | compare the feed with the warehouse; exit code 1 on a mismatch |
| `dip backup --out DIR [--label TEXT] [--json]` | write a verified snapshot plus `manifest.json` |
| `dip restore --from DIR [--force] [--json]` | replace the warehouse with a snapshot, after checking it |
| `dip selftest [--workdir DIR] [--json]` | verify this installation end to end |

Exit codes: `0` success, `1` verification failure, `2` pipeline busy (or a restore
blocked by a live lease), `3` a backup artifact that does not match its manifest. Bad input or an unreadable file also prints one `error:` line and exits `1`
(a damaged backup exits `3`, and an invalid or missing argument exits `2` with the usage text).

## How the pieces fit

```
      CSV feed                    one SQLite transaction per batch
 ┌───────────────┐   ┌──────────────────────────────────────────────────────────┐
 │ extract       │   │  landing rows  →  curated upserts  →  quarantine rows     │
 │  watermark    │   │        ↓                  ↓                 ↓             │
 │  filter       │   │  etl_landing        customers/orders   etl_quarantine    │
 │  (keyset)     │   │                                                          │
 └───────┬───────┘   │  batch ledger  →  checkpoint  →  run counters            │
         │           │  etl_batch         etl_checkpoint      etl_run           │
         │           └──────────────────────────┬───────────────────────────────┘
         │                                      │
   transform → validate → load          COMMIT ─┴─ everything, or nothing
```

Data and metadata commit together. That single decision is what makes the recovery
behaviour in the next section true rather than hopeful.

### Incremental extraction

The watermark is the pair `(updated_at, natural_key)`, compared as a tuple:

```sql
rows where (updated_at, natural_key) > (watermark_ts, watermark_key)
```

A plain `updated_at > watermark` loses rows when several records share a timestamp -
a normal outcome of a bulk update in a source system. Adding the natural key makes the
boundary exact: a tie group is consumed once and never replayed. `--lookback S` re-reads
a window behind the watermark to catch corrections that arrive late, and the stale-write
guard makes that safe.

### Recovery semantics

| Crash point | What is on disk | What the retry does |
| --- | --- | --- |
| before the batch transaction | previous batches only | re-extracts the batch and applies it |
| during the batch transaction | previous batches only (the open transaction is rolled back by SQLite on the next open) | re-derives the same batch id, applies it once |
| after `COMMIT` | the batch, its ledger row and the advanced checkpoint | skips the batch, continues from the watermark |
| after `COMMIT`, checkpoint lost | the batch and its ledger row | recognises the batch id in the ledger, advances the watermark, writes nothing |

`examples/crash_recovery.py` demonstrates the second and third rows by killing a child
process with `SIGKILL` - not an exception, an actual signal that no `except` block can
catch:

```
2. kill the process with SIGKILL mid-batch
   child exit code -9 (negative = killed by signal 9)
   committed: {'customers': 116, 'orders': 44, 'batches': 7, 'landing': 171}
   checkpoints: {'customers': '2026-01-05T15:00:00.000000Z @ C0120', 'orders': '2026-01-05T10:45:00.000000Z @ O00050'}
3. recover with a normal run
   extracted 251  loaded 250  quarantined 1  skipped 0
4. run again (nothing to do)
   extracted 0  loaded 0  quarantined 0  skipped 0
   repeated execution changed nothing: True
```

### Why data cannot be duplicated

Four independent guards, in order of how early they act:

1. **In-batch dedupe.** Repeated natural keys collapse to the newest version, with a
   deterministic tie-break on source position.
2. **Batch ledger.** `etl_batch.batch_id` is a hash of the batch content, so replaying
   the same rows derives the same id and the primary key refuses a second apply.
3. **Upsert.** `ON CONFLICT (natural_key) DO UPDATE` means the key exists once by
   constraint, not by convention.
4. **Guard predicate.** `WHERE excluded.content_hash <> target.content_hash AND
   julianday(excluded.source_updated_at) >= julianday(target.source_updated_at)` means an
   identical replay writes nothing and an older row can never overwrite a newer one. The
   comparison is on instants, not on the stored spelling, so a row written before
   timestamps kept fractional seconds is still ordered correctly.

### Quarantine, not a graveyard

A rejected record keeps its full source payload, the error codes that rejected it and
the run that saw it. Quarantine rows are unique on `(pipeline, entity, content_hash)`,
so a feed that keeps sending the same broken record occupies one row with a rising
`attempts` counter. `dip quarantine replay` re-runs the same rules against the stored
payload and promotes anything that now passes - typically because a missing parent
arrived. `dip quarantine discard` retires a record permanently. `dip quarantine export`
writes every matching row, and prefixes any cell (or `payload_json` value) whose first
visible character is `=`, `+`, `-`, `@`, a tab or a carriage return - including the
fullwidth forms and a formula hidden behind leading zero-width characters - with one
apostrophe, so opening the file in a spreadsheet cannot execute source data as a
formula. To read the export back, strip one leading apostrophe from such a cell or
value.

### Two kinds of verification

`dip verify` asks whether the warehouse is consistent with itself: every landed row is
accounted for once, every batch checksum recomputes, every checkpoint covers what
committed, no curated row exists without a landing record.

`dip reconcile` asks the harder question - does the warehouse agree with the *source*?
It re-reads the CSV feed, re-applies the published transform and validation rules to the
newest version of every key in the feed, and compares the result with the curated row,
column by column. It also accounts for every source key as loaded, quarantined or still
pending. Because it starts from the feed and not from the landing zone, an update the
watermark skipped fails here even though `verify` still passes.

The two are independent on purpose. A loader bug that writes the wrong value leaves the
ledger, the landing zone and the curated tables in perfect agreement, so `verify` says
`VERIFIED` and `reconcile` does not. `tests/test_reconcile.py` proves exactly that case.

```
$ python -m dip reconcile --db warehouse.db --source-dir data/raw
source data/raw  pipeline sales
entity     source  keys  landing  curated  quarantine  backlog
---------  ------  ----  -------  -------  ----------  -------
customers  121     120   121      116      4           0
orders     301     300   301      294      6           0

[PASS] source_keys_accounted_customers    customers: 120 source keys: 120 loaded or quarantined, 0 unaccounted
[PASS] no_phantom_keys_orders             orders: 0 curated keys are absent from the feed
[PASS] ledger_matches_landing_orders      orders: ledger row_count 301 vs landing rows 301
[PASS] checkpoint_covers_landed_orders    orders: 0 keys sit at or below the checkpoint without a landing record
[PASS] projection_matches_warehouse_orders orders: 300 source keys re-derived from their newest feed version, 0 disagree with the warehouse
[PASS] pipeline_idle                      pipeline 'sales' holds no lease
...
RECONCILED
```

`source` counts rows and `keys` counts distinct natural keys, which is why the customers
line reads 121 and 120: the feed repeats one customer and the loader collapses it.

## Backup, restore and restart

`dip backup` takes a consistent online snapshot with SQLite's backup API and writes a
`manifest.json` next to it: SHA-256, size, row counts, checkpoint positions, ledger
totals, fence values and the outcome of the same checks `dip verify` runs.

`dip restore` refuses anything that does not match its manifest, refuses to replace a
database whose pipeline lease is live, checkpoints the target's own WAL into its main
file, removes the previous database's `-wal`/`-shm` sidecars and then renames the new
file into place - one atomic switch - before verifying the result.

```
$ python -m dip backup --db warehouse.db --out backups/after-v1
snapshot backups/after-v1  (unlabelled)
  sha256  3b4a13bce2fba9d866fe07ccb723581871a0d3c540901452b418dba2fd156635
  size    376832 bytes
  schema  version 3
  counts  {'customers': 116, 'orders': 294, 'etl_batch': 10, ...}
  verify  VERIFIED

$ python -m dip restore --db restored.db --from backups/after-v1
restored restored.db from backups/after-v1
  replaced existing database: False
  stale sidecars removed:     none
  counts                      {'customers': 116, 'orders': 294, ...}
  [PASS] integrity_check            PRAGMA integrity_check = ok
  [PASS] counts_match_manifest      {'customers': 116, ...} vs manifest {...}
  [PASS] checkpoints_match_manifest 2 checkpoint rows match the manifest
  [PASS] warehouse_verified         VERIFIED
  [PASS] lease_released             0 lease row(s) expired so the next run can take over

RESTORED
```

The next run on a restored database resumes from the checkpoint inside the snapshot. A
lease row captured by the snapshot is expired rather than deleted, so the fence counter
keeps increasing and a writer fenced out before the restore stays fenced out after it.

## Release readiness

```bash
dip selftest                    # installation and end-to-end behaviour, ~1 second
python examples/release_demo.py # from a checkout: SIGKILL, recovery, snapshot, restore, resume
python examples/crash_recovery.py
```

`dip selftest` runs twelve checks against the code that is actually installed: the feed
is deterministic, the first run loads and quarantines, a repeat run writes nothing, the
warehouse verifies, the source reconciles, the snapshot is verifiable, the restore
reproduces the warehouse, and a run on the restored copy writes nothing new.

`examples/release_demo.py` writes `evidence.json` with the numbers it observed and exits
non-zero if any assertion fails. See [docs/release.md](https://github.com/Vision1224/data-integration-patterns/blob/main/docs/release.md) for the full
release runbook.

## Synthetic data

`src/dip/synth.py` is seeded and clock-free: the same seed produces byte-identical
CSVs, and every timestamp comes from a fixed base date. Version 1 carries twelve
deliberate defects (bad email, unknown country, unparseable timestamp, unsupported
currency, orphan order, negative amount, unknown status, impossible timestamps, stale
duplicates). Version 2 delivers updates, soft deletes, new rows, two new defects and
the missing customer that makes the quarantined order loadable. See the module
docstring for the full table.

## Tests

```bash
pip install -e ".[dev]"
python -m pytest
```

No network, no sleeps, no mocks in the suite. The recovery suite starts a real
child process and kills it with `SIGKILL`. The verification suite corrupts the warehouse
in nine different ways and asserts that the matching check fails, so `dip verify` is not
a checker that always says yes. The reconciliation suite tampers with a curated value and
asserts that `verify` still passes while `reconcile` fails. The backup suite attacks the
artifact - a flipped byte, a missing manifest, an uncommitted write, a live lease, a stale
WAL sidecar, a future schema version - and asserts the refusal each time.

## Project layout

```
src/dip/
  extract.py      watermark keyset selection, CSV reading, batching
  transform.py    normalisation: timestamps, money, country, currency, booleans
  validate.py     business rules, referential integrity, severity handling
  load.py         classification, idempotent upserts, stale-write guard
  quarantine.py   rejected-record store, dedupe, known-bad cache
  repair.py       replay and discard of quarantined records
  checkpoint.py   high-water mark read/advance/reset
  runlog.py       run lifecycle, fenced lease, orphan detection
  pipeline.py     orchestration and the batch transaction
  verify.py       internal integrity checks
  reconcile.py    source-to-warehouse reconciliation, projection diffing
  backup.py       verified snapshot, guarded restore
  selftest.py     installation self-check (`dip selftest`)
  chaos.py        SIGKILL failure injection (`python -m dip.chaos`)
  synth.py        deterministic synthetic feeds
  cli.py          command line interface
examples/         quickstart, incremental_and_repair, crash_recovery, release_demo
scripts/          crash_worker.py - thin wrapper around `python -m dip.chaos`
docs/             architecture, patterns, operations runbook, release runbook
tests/            deterministic test suite
```

## Design notes and limits

* **Batches bound the rework.** `--batch-size` sets how much a crash can cost. Small
  batches redo little; large batches commit faster. There is no checkpoint per row.
* **File feeds are scanned whole.** Extraction filters a full CSV read rather than
  seeking, which is correct for file drops and wrong for huge tables. A database source
  would push the same keyset predicate into SQL.
* **Fenced single writer.** One lease per pipeline, enforced by `etl_lock`, with an
  expiry and a fencing token: a run whose lease expired mid-flight stops before its next
  batch instead of writing behind the new owner. A killed process cannot wedge the
  pipeline either, because the expiry lets the next run take over. Concurrent readers are
  fine (WAL mode).
* **`synchronous=FULL`.** Commits are durable before returning, which costs throughput
  and buys the crash guarantees this repository claims.
* **Poison records are re-examined once.** A row whose watermark cannot be parsed has no
  position in the stream, so it is always a candidate; the quarantine content-hash cache
  keeps that from becoming repeated work.
* **No SCD-2 history.** The curated tables hold the current version plus a
  `row_version` change counter. Full history would be a separate append-only table.
* **Reconciliation reads the whole feed.** It is a completion check, not a monitoring
  probe: it re-reads every source row and diffs the landed projection, so it costs what a
  full scan costs and should run against a quiet pipeline. A live lease is reported, so a
  partial view cannot be mistaken for a finished load.
* **Reconciliation shares the rules, not the writer.** It calls the same transform and
  validation functions as the pipeline - that is the definition it reconciles against -
  but none of the loader. A loader bug therefore cannot hide itself in the checker.
* **A restore is offline.** It refuses to replace a database with a live lease, because
  the running process holds the old file open and its work would be dropped. The snapshot's
  own lease row is expired, never deleted, so the fence keeps increasing.
* **The snapshot is one file.** It is checkpointed out of WAL (journal mode `DELETE`), so
  the artifact does not depend on a `-wal` companion surviving the journey.

## Documentation

* [docs/architecture.md](https://github.com/Vision1224/data-integration-patterns/blob/main/docs/architecture.md) - schema, transaction boundaries, data flow
* [docs/patterns.md](https://github.com/Vision1224/data-integration-patterns/blob/main/docs/patterns.md) - each pattern, the problem it solves, where it lives
* [docs/operations.md](https://github.com/Vision1224/data-integration-patterns/blob/main/docs/operations.md) - runbook for interrupted runs, poison records, backfills
* [docs/release.md](https://github.com/Vision1224/data-integration-patterns/blob/main/docs/release.md) - installation, reconciliation gate, backup and restore, release checklist

## License

MIT - see [LICENSE](https://github.com/Vision1224/data-integration-patterns/blob/main/LICENSE).

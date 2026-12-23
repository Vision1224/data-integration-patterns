# data-integration-patterns

A small, complete ETL toolkit in Python and SQLite. It extracts from CSV feeds,
transforms and validates each record, loads incrementally, quarantines what it cannot
accept, and recovers correctly when a process dies in the middle of a batch.

There are no services to run and no dependencies beyond the standard library. The
whole pipeline is one database file plus a directory of CSV files.

```
$ python -m dip generate --out data/raw --version 1
$ python -m dip run --source-dir data/raw
run run-20260105T090000Z-3f9ac1b2  pipeline=sales  status=succeeded
  extracted 422  loaded 410 (inserted 410, updated 0)  quarantined 10  skipped 2  batches 10
  customers  scanned  121  extracted  121  loaded  116  quarantined   4  skipped    1
  orders     scanned  301  extracted  301  loaded  294  quarantined   6  skipped    1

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
| Failure recovery | `src/dip/runlog.py`, `scripts/crash_worker.py` | `tests/test_recovery.py` (real `SIGKILL`) |
| Synthetic datasets | `src/dip/synth.py` | byte-identical output for a fixed seed |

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

# 6. prove the warehouse is consistent
python -m dip verify --db warehouse.db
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

Exit codes: `0` success, `1` verification failure, `2` pipeline busy or a refused
confirmation.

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
   checkpoints: {'customers': '2026-01-05T15:00:00Z @ C0120', 'orders': '2026-01-05T10:45:00Z @ O00050'}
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
   excluded.source_updated_at >= target.source_updated_at` means an identical replay
   writes nothing and an older row can never overwrite a newer one.

### Quarantine, not a graveyard

A rejected record keeps its full source payload, the error codes that rejected it and
the run that saw it. Quarantine rows are unique on `(pipeline, entity, content_hash)`,
so a feed that keeps sending the same broken record occupies one row with a rising
`attempts` counter. `dip quarantine replay` re-runs the same rules against the stored
payload and promotes anything that now passes - typically because a missing parent
arrived. `dip quarantine discard` retires a record permanently.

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

163 tests, no network, no sleeps, no mocks. The recovery suite starts a real child
process and kills it with `SIGKILL`. The verification suite corrupts the warehouse in
nine different ways and asserts that the matching check fails, so `dip verify` is not
a checker that always says yes.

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
  verify.py       independent integrity and reconciliation checks
  synth.py        deterministic synthetic feeds
  cli.py          command line interface
examples/         three runnable programs
scripts/          crash_worker.py - the chaos tool used by the recovery demo
docs/             architecture, patterns, operations runbook
tests/            173 deterministic tests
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

## Documentation

* [docs/architecture.md](docs/architecture.md) - schema, transaction boundaries, data flow
* [docs/patterns.md](docs/patterns.md) - each pattern, the problem it solves, where it lives
* [docs/operations.md](docs/operations.md) - runbook for interrupted runs, poison records, backfills

## License

MIT - see [LICENSE](LICENSE).

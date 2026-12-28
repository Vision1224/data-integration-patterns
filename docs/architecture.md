# Architecture

## Shape

One SQLite file holds two planes. They share the file so that a data write and the
metadata describing it can commit in the same transaction.

```
control plane (etl_*)                    data plane
├── etl_schema        schema version     ├── customers
├── etl_run           one row per attempt └── orders
├── etl_lock          one lease per pipeline
├── etl_checkpoint    high-water mark per (pipeline, entity)
├── etl_batch         idempotency ledger
├── etl_landing       every extracted row, verbatim
└── etl_quarantine    rejected rows, deduplicated
```

`customers` and `orders` are what consumers query. Everything else exists to make the
writes to those two tables correct, explainable and recoverable.

## Data flow

```
CSV feed (ordered by updated_at, natural_key)
    │
    ├─ extract.extract()          filter by watermark, drop known-bad payloads, sort
    │
    ├─ extract.batch()            slice into fixed-size batches
    │
    └─ for each batch, one transaction:
          1. etl_batch row            (identity: content hash, counts zeroed)
          2. etl_landing rows         (every row, accepted or rejected)
          3. transform + validate     (pure functions, no I/O)
          4. customers/orders upserts (idempotent, guarded)
          5. etl_quarantine rows      (rejects, deduplicated by content hash)
          6. etl_batch finalisation   (loaded/quarantined/skipped counts)
          7. etl_checkpoint advance   (only if the new watermark is not older)
          8. etl_run counters         (incremented, so a dead run reports what it did)
       COMMIT
```

Steps 1-8 are one atomic unit. If the process dies anywhere inside it, SQLite rolls the
whole thing back on the next open, and the retry repeats it from step 1.

## Why the ledger comes first

`etl_landing` has a foreign key to `etl_batch`. Inserting the ledger row first satisfies
that key from the first landing insert; the counters are finalised at step 6, still
inside the same transaction. No reader can observe the placeholder values.

## Checkpoint protocol

```python
watermark = (max updated_at in batch, natural key at that maximum)
```

* Written in the same transaction as the data, so the pair can never disagree.
* Monotonic: `checkpoint.advance` refuses to move the watermark backwards.
* Content-addressed batches: `batch_id = sha256(pipeline|entity|first_key|last_key|
  count|checksum)[:24]`. Two runs that see the same rows derive the same id, which is how
  a replay is recognised without a coordination service.
* `checksum = sha256` over `(source_row, content_hash)` pairs, recomputable from the
  landing zone - which is exactly what `dip verify` does.

## Concurrency

`etl_lock` holds one lease per pipeline with an absolute expiry. `start_run` refuses to
proceed while a live lease exists (`PipelineBusy`, CLI exit code 2) and takes over an
expired one. WAL mode allows readers during a write; `BEGIN IMMEDIATE` means two writers
queue rather than deadlock.

Expiry alone is not enough. A run can outlive its TTL - a slow batch, a paused VM - and
keep writing after another process has taken over. The lease therefore carries a
**fencing token** (`etl_lock.fence`) that increments on every takeover:

* every write transaction starts with `runlog.assert_lease`, one statement that renews
  the expiry *and* proves ownership (`WHERE run_id = ? AND fence = ?`);
* a superseded writer's statement matches zero rows, so it raises `LeaseLost` and stops
  before touching data, counters or the checkpoint;
* `finish_run` refuses to finalise a superseded run, so the `aborted` verdict written by
  the new owner is not overwritten by the old process's `failed`.
* Success paths finalise through `runlog.close_run`, which raises `LeaseLost` when the
  lease has moved on. Reporting success from a superseded run would print `succeeded`
  and exit `0` while the run row says `aborted` - a false success, and the last window a
  takeover can open.

Renewal is bounded: once per batch, inside the batch transaction, not per row.

## Run lifecycle

```
running ──commit──► succeeded
   │
   ├──exception──► failed    (error recorded, data from the failed batch rolled back)
   │
   └──SIGKILL────► running   (stays 'running' on disk)
                       │
                       └──next start_run──► aborted ("orphaned: ...")
```

An aborted run keeps the counters it had committed, because those counters are
incremented inside each batch transaction rather than at the end.

## Verification model

`dip verify` does not trust the loader. It reconciles three independent records of what
happened:

| Check family | Question |
| --- | --- |
| `landing_accounted_*` | does the ledger's `row_count` equal the landing rows? |
| `ledger_balanced_*` | does every batch satisfy `row_count = loaded + quarantined + skipped`? |
| `batch_checksums_*` | does the ledger checksum still match the landing payloads? |
| `every_source_key_resolved_*` | is every source key in a curated table or the quarantine? |
| `no_phantom_rows_*` | is every curated row backed by a landing record? |
| `checkpoint_current_*` | is the watermark at or ahead of the last committed batch? |
| `orders_reference_customers` | is every order's customer present? |
| `quarantine_linked_to_batch` | does every quarantine row point at a real batch? |
| `sqlite_integrity`, `schema_version` | is the file itself sound? |

Two informational checks (`quarantine_backlog`, `runs_not_stuck`) report state without
failing the run.

## Verification model

Two checks answer two different questions, and the release needs both.

`dip verify` (`verify.py`) asks whether the warehouse is consistent with *itself*. It does
not trust the loader: it re-reads the ledger, the landing zone and the curated tables and
reconciles them.

| Check family | Question |
| --- | --- |
| `landing_accounted_*` | does the ledger's `row_count` equal the landing rows? |
| `ledger_balanced_*` | does every batch satisfy `row_count = loaded + quarantined + skipped`? |
| `batch_checksums_*` | does the ledger checksum still match the landing payloads? |
| `every_source_key_resolved_*` | is every source key in a curated table or the quarantine? |
| `no_phantom_rows_*` | is every curated row backed by a landing record? |
| `checkpoint_current_*` | is the watermark at or ahead of the last committed batch? |
| `orders_reference_customers` | is every order's customer present? |
| `quarantine_linked_to_batch` | does every quarantine row point at a real batch? |
| `sqlite_integrity`, `schema_version` | is the file itself sound? |

Two informational checks (`quarantine_backlog`, `runs_not_stuck`) report state without
failing the run.

`dip reconcile` (`reconcile.py`) asks whether the warehouse agrees with the *source*. It
re-reads the CSV feed, picks the newest version of each key from the feed, re-applies the
publishable rules (`transform`, `validate`) to it, and diffs the result with the curated
row - column by column, not just by count. Starting from the feed rather than the landing
zone is what catches an update the watermark skipped: the landing zone only ever holds
what the pipeline processed.

| Check family | Question |
| --- | --- |
| `source_keys_accounted_*` | can every source key be found in a curated table or the quarantine? |
| `no_phantom_keys_*`, `landed_keys_within_feed_*` | does the warehouse hold keys the feed no longer has? |
| `ledger_matches_landing_*`, `ledger_balanced_*` | do the ledger and the landing zone still agree? |
| `checkpoint_within_feed_*` | is the watermark inside the feed's position range? |
| `checkpoint_covers_landed_*` | is the watermark past a key that never landed? |
| `projection_matches_warehouse_*` | does the newest source version of each key re-derive to the stored row? |
| `backlog_*` (informational) | how much of the feed is still ahead of the checkpoint? |

The split matters. A loader that writes the wrong value leaves the ledger, the landing
zone and the curated tables in perfect agreement, so `verify` passes and `reconcile`
fails. The tests for both suites assert that case.

## Modules and dependencies

```
cli ─► pipeline ─► extract, transform, validate, load, quarantine, checkpoint, runlog
         │
         └─► schema, db, models, entities, timeutil

repair ─► quarantine, validate, load, pipeline (statement constants only)
verify ─► independent SQL, no imports from the write path except batch_checksum
reconcile ─► extract (reader), transform, validate, verify.Check
backup ─► schema, db, verify
selftest ─► pipeline, verify, reconcile, backup, synth
chaos ─► pipeline (hooks only)
synth  ─► entities, timeutil
```

`verify` deliberately does not reuse loader logic beyond the checksum function: a bug in
the write path must be visible to the checker. `reconcile` reuses the *rules* - they are
the definition it reconciles against - but never the loader. `backup` and `reconcile`
open the database read-only in effect: neither takes the lease, writes a row or advances a
checkpoint, which is what lets them run beside a live pipeline.

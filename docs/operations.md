# Operations runbook

## Daily run

```bash
python -m dip run --db warehouse.db --source-dir data/raw --batch-size 500
python -m dip verify --db warehouse.db || alert "warehouse verification failed"
```

`run` exits `0` on success, `1` on bad input or an unexpected error, `2` when another run holds the
lease. Treat `2` as "try again later", not as a failure.

Exit `2` also covers a run that was superseded while it was working, including a
takeover that lands after the final batch but before the run is closed: the message reads
`no longer owns pipeline ...`, followed by `the run was superseded: only batches
committed before the takeover are kept`. That run is already closed as `aborted` by the
process that took over, and everything it committed is intact. Just re-run. A superseded
run never exits `0`, so a green cron job means the run really finished.

## An interrupted run

Symptom: the process was killed, or the host rebooted, and `dip status` shows a run
stuck in `running`.

Nothing to do but re-run.

```bash
python -m dip status            # the dead run is still 'running' at this point
python -m dip run --db warehouse.db --source-dir data/raw
python -m dip status            # the dead run is now 'aborted', the new run 'succeeded'
```

What happens underneath:

1. The next `start_run` finds the lease expired, takes it over, and closes every other
   `running` run for that pipeline as `aborted`.
2. The open transaction of the dead process was already rolled back by SQLite when the
   file was opened.
3. Extraction resumes at the checkpoint, which only ever covers committed batches.

If the lease has not expired yet, `run` exits `2`. Wait for it, or check that the old
process is really gone:

```bash
python -m dip status --json | grep lease
```

There is no force-unlock command on purpose: an operator should confirm the old process
is dead rather than silently stealing a live lease. The TTL defaults to 300 seconds and
is settable with `--lease-seconds`.

## Duplicate or missing rows after a recovery

Run the checker first. It distinguishes the two cases:

```bash
python -m dip verify --db warehouse.db
```

* `every_source_key_resolved_*` failing means source keys are in neither the curated
  table nor the quarantine - data was lost, and the offending keys can be found with the
  SQL in `src/dip/verify.py::UNRESOLVED_SQL`.
* `no_phantom_rows_*` failing means curated rows have no landing record - something wrote
  to the table outside the pipeline.
* `landing_accounted_*` or `batch_checksums_*` failing means the ledger and the landing
  zone disagree; the warehouse was edited outside the pipeline.

Duplicates are structurally impossible (`PRIMARY KEY` plus `ON CONFLICT`), so a
duplicate report almost always means a second pipeline name writing the same tables.
Check `SELECT pipeline, COUNT(*) FROM etl_batch GROUP BY pipeline`.

## A record that keeps getting rejected

```bash
python -m dip quarantine list --db warehouse.db --entity orders
python -m dip quarantine list --db warehouse.db --entity orders --json
```

The `error_codes` column is the reason. `attempts > 1` means it has been re-examined
(each explicit `replay` bumps it).

Three outcomes:

| Situation | Action |
| --- | --- |
| the parent record has now arrived | `dip quarantine replay --entity orders` |
| the source will be fixed and re-sent | nothing; the fixed payload has a different content hash and is processed normally |
| the record is not worth keeping | `dip quarantine discard --id N` |

Discarded payloads are not retried by extraction, so the backlog stops growing.

## A backfill or a disaster recovery

Clearing the checkpoint makes the next run re-read the whole feed:

```bash
python -m dip reset --db warehouse.db --entity orders --yes
python -m dip run --db warehouse.db --source-dir data/raw
```

The ledger still prevents already-applied batches from being applied twice. Expect
`applied_already` counters instead of inserts, and confirm with `dip verify`.

A full reload without touching the checkpoint:

```bash
python -m dip run --db warehouse.db --source-dir data/raw --full
```

Same guarantee: idempotent by construction, so `--full` is safe to run at any time.

## Late-arriving corrections

A source that sends a correction with an older `updated_at` than the current watermark
is invisible to a plain incremental run. Widen the window:

```bash
python -m dip run --db warehouse.db --source-dir data/raw --lookback 86400
```

The stale-write guard means an old row can never overwrite a newer one, so a generous
lookback costs re-reading and nothing else.

## Restoring from a backup

```bash
dip backup --db warehouse.db --out backups/pre-v3 --label "before feed v3"
```

The snapshot directory holds `warehouse.db` and `manifest.json`. The database is
checkpointed out of WAL, so it is a single self-contained file; the manifest records the
SHA-256, the counts, the checkpoints and the result of `dip verify` at snapshot time.

```bash
dip restore --db warehouse.db --from backups/pre-v3
```

`restore` checks the artifact against its manifest first and refuses anything that does
not match (`3`). It refuses to replace a database whose pipeline lease is live (`2`)
unless `--force` is given, because the running process holds the old file open and its
work would be dropped. It copies the artifact next to the target, checkpoints the target's
own WAL into its main file, removes its stale `-wal`/`-shm` files and only then renames
the new file into place - one atomic switch, so a crash mid-restore leaves either the old
database or the new one. Any lease row the snapshot captured is expired (never deleted,
so the fence keeps increasing), and then `dip verify` runs on the result.

After a restore, the next run resumes from whatever checkpoint the copy contains:

```bash
dip run --db warehouse.db --source-dir data/raw
dip verify --db warehouse.db
dip reconcile --db warehouse.db --source-dir data/raw
```

Restoring into a new path is the safe rehearsal:

```bash
dip restore --db rehearsal.db --from backups/pre-v3
dip verify --db rehearsal.db
```

## Confirming the warehouse agrees with the source

`dip verify` only proves internal consistency. To compare against the feed itself:

```bash
dip reconcile --db warehouse.db --source-dir data/raw
```

`reconcile` re-reads the feed, re-applies the transform and validation rules to the
newest version of each key in the feed, and diffs the result with the curated tables.
Exit `1` means the warehouse and the feed disagree; the failing check names say which
way:

| Failure | Meaning |
| --- | --- |
| `source_keys_accounted_*` | source keys are in neither the warehouse nor the quarantine |
| `no_phantom_keys_*` | curated rows that the feed does not contain |
| `projection_matches_warehouse_*` | the newest source version of a key differs from the stored row |
| `checkpoint_within_feed_*` | the watermark sits past the newest source position |
| `checkpoint_covers_landed_*` | the watermark is past a key that was never landed |

`backlog_*` is informational and counts what is still ahead of the checkpoint. Reconcile
against a quiet pipeline; a live lease is reported so the numbers are not mistaken for a
finished load.

## Exporting the quarantine

```bash
dip quarantine export --db warehouse.db --out quarantine.csv
```

The export contains every matching row; it is not capped. A cell (and any string value
inside `payload_json`) whose first visible character is `=`, `+`, `-`, `@`, a tab or a
carriage return is written with one leading apostrophe, the OWASP mitigation for CSV
formula injection, so a spreadsheet cannot execute source data. The check also covers the
fullwidth forms (`＝`, `＋`, `－`, `＠`) and a formula hidden behind leading zero-width or
other invisible characters. Leading apostrophes are escaped the same way, so reading the
file back is exact: strip one leading apostrophe from any cell or `payload_json` value
that starts with one.

## Monitoring queries

```sql
-- throughput and rejects per run
SELECT run_id, status, rows_extracted, rows_loaded, rows_quarantined, rows_skipped
FROM etl_run ORDER BY started_at DESC LIMIT 10;

-- current position
SELECT * FROM etl_checkpoint;

-- what is stuck
SELECT entity, error_codes, COUNT(*) FROM etl_quarantine
WHERE status = 'open' GROUP BY entity, error_codes ORDER BY 3 DESC;

-- batches that took the longest to commit (spot slow feeds)
SELECT entity, COUNT(*), SUM(row_count) FROM etl_batch GROUP BY entity;
```

## Known limits

* One writer per pipeline name. Sharding across pipelines is possible
  (`--pipeline`), but two pipelines writing the same tables will not coordinate.
* File sources are scanned in full and filtered in Python. For a large table source,
  push the same keyset predicate into the source query.
* No history table: the curated tables keep the current version and a `row_version`
  counter. Add an append-only history table if point-in-time queries are required.

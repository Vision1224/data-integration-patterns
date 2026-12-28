# Patterns

Each section states the problem, the pattern, and where to read the code.

## 1. Keyset watermark, not a timestamp cursor

**Problem.** `WHERE updated_at > :watermark` silently drops rows when several records
share a timestamp. Using `>=` reprocesses the entire tie group forever.

**Pattern.** Watermark on the pair `(updated_at, natural_key)`, compared as a tuple.
Because timestamps are canonicalised to the fixed-width form
`YYYY-MM-DDTHH:MM:SS.ffffffZ`, that comparison is a plain string comparison. The
fraction is always present: dropping it would make a second-precision watermark sort
after a sub-second update in the same second and hide that update.

```python
if position <= watermark.as_tuple() and not in_lookback_window:
    continue
```

`src/dip/extract.py`, `src/dip/checkpoint.py`. Test:
`test_timestamp_tie_is_resolved_by_the_natural_key`.

## 2. Batch as the unit of atomicity

**Problem.** Per-row commits are slow and leave partial records; one commit for the
whole load redoes everything after a crash.

**Pattern.** A fixed-size batch, one transaction, with the data and all metadata inside
it. `--batch-size` is the knob that trades throughput against rework.

`src/dip/pipeline.py::_process_batch`. Test: `test_a_failed_batch_rolls_back_completely`.

## 3. Atomic checkpoint

**Problem.** A checkpoint written in a separate transaction from the data is either
ahead (rows skipped, data lost) or behind (rows replayed). Both are silent.

**Pattern.** The checkpoint update is the last statement of the same transaction that
wrote the data. Neither can happen without the other.

`src/dip/pipeline.py`, `src/dip/checkpoint.py`. Test:
`test_the_retry_after_a_failure_completes_without_duplicates`.

## 4. Content-addressed batch identity (idempotency ledger)

**Problem.** Recovery must be safe even if the checkpoint is lost, restored from a backup
or reset by an operator.

**Pattern.** `batch_id = sha256(pipeline|entity|first_key|last_key|count|checksum)`.
The ledger is a primary key on that value, so the same batch can be applied at most once
however many times it is submitted.

`src/dip/pipeline.py::derive_batch_id`. Test:
`test_resetting_the_checkpoint_does_not_duplicate_data`.

## 5. Idempotent upsert with a guard predicate

**Problem.** A replayed batch must not create a second row, must not bump a change
counter for identical data, and must never let an old version overwrite a new one.

**Pattern.**

```sql
INSERT INTO customers (...) VALUES (...)
ON CONFLICT (customer_id) DO UPDATE SET
    ...,
    row_version = customers.row_version + 1
WHERE excluded.content_hash <> customers.content_hash
  AND excluded.source_updated_at >= customers.source_updated_at
```

A pre-read classifies the row as insert / update / unchanged / stale so the run report
explains *why* nothing was written. The predicate repeats the classification inside SQL
as a second line of defence.

`src/dip/load.py`. Tests: `test_replaying_an_identical_row_writes_nothing`,
`test_an_older_version_cannot_overwrite_a_newer_one`.

## 6. Deterministic in-batch dedupe

**Problem.** Source systems deliver the same record twice, sometimes in the same extract.

**Pattern.** Group by natural key, keep the maximum `(updated_at, source_row)`. The
source row number breaks timestamp ties, so the winner depends only on the data and not
on file-system or dictionary ordering.

`src/dip/transform.py::dedupe_latest`. Test: `test_dedupe_is_order_independent`.

## 7. Landing zone

**Problem.** When a number looks wrong, "what did the source actually send?" must have
an answer that does not depend on the transform being correct.

**Pattern.** Every extracted row is written verbatim as JSON before it is validated, in
the same transaction as the load. That gives an audit trail, makes reconciliation exact
(`landing rows == ledger row_count`) and lets the checksum be recomputed later.

`src/dip/pipeline.py::_land`. Test: `test_a_missing_landing_row_is_detected`.

## 8. Quarantine with content-hash dedupe

**Problem.** A rejected record must not vanish, and a feed that resends it must not grow
the backlog without bound.

**Pattern.** Store the payload, the error codes and the run. Unique on
`(pipeline, entity, content_hash)`; a repeat increments `attempts` and refreshes
`last_attempt_at`. Extraction consults the open/discarded hashes and does not retry
payloads it has already judged.

`src/dip/quarantine.py`. Tests: `test_known_bad_payloads_are_not_reprocessed_on_every_run`,
`test_replay_leaves_genuinely_bad_records_in_quarantine`.

## 9. Replay as an explicit repair

**Problem.** A record rejected for a missing parent becomes loadable when the parent
arrives. Without a repair path the quarantine is a graveyard.

**Pattern.** Re-run the same transform and validation rules against the stored payload
inside a repair run. Promoted records are loaded and marked `replayed`; failures keep
their counter. Replay never moves a checkpoint - it is not a stream advance.

`src/dip/repair.py`. Test:
`test_quarantine_replay_loads_a_record_once_its_parent_arrives`.

## 10. Lease with expiry

**Problem.** Two pipeline processes writing the same warehouse corrupt the checkpoint;
a killed process must not block the pipeline forever.

**Pattern.** `etl_lock` holds `(pipeline, run_id, lease_expires_at, fence)`. A live lease
makes the second process fail fast; an expired lease is taken over, the previous run is
closed as `aborted`, and `fence` is incremented.

The fence is what makes the takeover safe. Every write transaction begins with a
conditional renewal (`WHERE run_id = ? AND fence = ?`), so a writer whose lease expired
mid-run discovers the takeover on its next batch and stops instead of writing behind the
new owner. Without it, a slow run overwrites the new checkpoint and deletes the new
owner's lock when it finally exits.

`src/dip/runlog.py`. Tests: `test_a_leased_pipeline_refuses_a_concurrent_run`,
`test_an_orphaned_run_is_closed_when_the_next_run_starts`,
`test_a_superseded_run_stops_before_its_next_batch`,
`test_a_stale_writer_cannot_finalise_or_steal_the_lock`.

## 11. Counters that survive a kill

**Problem.** A run that dies mid-flight should report the work it actually committed, not
zero and not everything.

**Pattern.** Increment `etl_run` counters inside each batch transaction. The run row is a
live progress record, consistent with the ledger by construction.

`src/dip/runlog.py::record_batch_progress`. Test:
`test_the_run_record_reports_only_committed_work`.

## 12. Severity: warn and load, or reject and quarantine

**Problem.** Not every data-quality finding should stop a load, and one bad cell must not
abort a batch of thousands.

**Pattern.** Transform and validation return `Issue` objects with a severity. `error`
rejects the record; `warning` loads it and records the finding. Neither raises.

`src/dip/models.py`, `src/dip/validate.py`. Test:
`test_unknown_segment_is_only_a_warning`.

## 13. Values bound, never interpolated

**Problem.** String-built SQL is the classic injection path and also breaks on a quote
in a name.

**Pattern.** Every value is a bound parameter. Table and column names come from
`entities.py`, never from data. The rule is enforced structurally: a test parses the
package with `ast` and rejects any `execute*` call whose SQL argument is computed.

`tests/test_security.py::test_no_sql_is_built_from_data`.

## 14. Independent verification

**Problem.** "The pipeline exited 0" is not evidence that the data is right.

**Pattern.** A checker that re-reads the ledger, the landing zone and the curated tables
and reconciles them, including a checksum recomputation. Nine tests corrupt the warehouse
in specific ways and assert that the matching check fails.

`src/dip/verify.py`, `tests/test_verify.py`.

## 15. Reconciliation against the source

**Problem.** Internal consistency is not agreement with the source. A loader that writes
the wrong value leaves every record inside the warehouse consistent with every other, so
`verify` passes and the number published is wrong.

**Pattern.** A second checker with the opposite dependency: it reads the *feed*, groups
the landing zone by natural key, re-applies the same transform and validation rules to the
newest landed payload, and diffs the result with the curated row column by column. It
shares the rules - those are the definition of correct - but never the writer. It also
accounts for every source key as loaded, quarantined or backlog, and refuses to accept a
watermark that sits past data it never landed.

**Cost.** A full feed scan. That is why it is a release gate rather than a monitoring
probe, and why a live lease is reported in the output.

`src/dip/reconcile.py`, `tests/test_reconcile.py`.

## 16. Verified snapshot, guarded restore

**Problem.** A backup is a promise. Restoring a corrupt or mismatched file silently, or
onto a database whose writer is still running, turns a recovery into a second incident.

**Pattern.** The artifact carries its own description: `manifest.json` holds the SHA-256,
size, row counts, checkpoints, ledger totals, fence values and the result of `verify`. The
copy is taken with SQLite's online backup API (one consistent snapshot, not a file copy)
and checkpointed out of WAL so it is a single self-contained file. Restore checks the
manifest first, refuses a live lease, removes the previous database's `-wal`/`-shm` before
renaming the new file into place, expires (never deletes) the snapshot's lease row so the
fence keeps increasing, and then verifies the result.

`src/dip/backup.py`, `tests/test_backup.py`.

## 17. Failure injection as a first-class tool

**Problem.** A recovery test written with a raised exception exercises the `except` block,
not the crash. It proves the wrong thing.

**Pattern.** Ship the chaos tool inside the package (`python -m dip.chaos`), have it
`SIGKILL` itself at a chosen batch and point, and let the demos and tests spawn it. No
cleanup runs, so what SQLite leaves on disk is what a power loss would leave. Because it
lives in the package, the demonstration also works from an installed wheel.

`src/dip/chaos.py`, `tests/test_recovery.py`, `examples/release_demo.py`.

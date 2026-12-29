# Release runbook

What to do before calling a version of this toolkit releasable, and what to do when a
warehouse has to be rebuilt from a snapshot. Every step below produces evidence that can
be attached to the release record.

## 1. Install

```bash
python -m venv .venv && . .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install dist/dip_etl-<version>-py3-none-any.whl
dip --version
```

The package has no runtime dependencies, so a wheel install never reaches the network.
From a checkout, `python -m pip install -e ".[dev]"` installs the same entry point plus
`pytest`.

## 2. Installation self-test

```bash
dip selftest
```

Twelve checks, about a second, no network, everything under a temporary directory that is
removed afterwards (`--workdir DIR` keeps it and refuses a directory that already holds a
file it would write, `--json` prints machine-readable output).

| Check | What it proves |
| --- | --- |
| `runtime` | the interpreter and SQLite in use, and the package location |
| `deterministic_feed` | one seed produces byte-identical feeds twice |
| `first_run` | the pipeline loads and quarantines |
| `rows_accounted` | extracted = loaded + quarantined + skipped |
| `repeat_run_is_idempotent` | a second run extracts nothing and changes nothing |
| `warehouse_verified` | `dip verify` passes |
| `source_reconciled` | `dip reconcile` passes |
| `backup_verified` | the snapshot matches its manifest and passes verification |
| `restore_verified` | the restore reproduces the snapshot |
| `restored_copy_reconciled` | the restored copy agrees with the feed |
| `resume_from_restored` | a run on the restored copy writes nothing new |
| `no_duplicate_keys` | no duplicated natural keys |

A failure prints the check that failed and exits `1`. The self-test never says "passed"
without the numbers behind it.

## 3. Test suite

```bash
python -m pytest
```

Deterministic: no network, no sleeps, no mocks. The recovery and release-demo tests
deliver a real `SIGKILL` to a child process, so they exercise the crash path rather than
an injected exception.

## 4. Release demonstration

```bash
python examples/release_demo.py --workdir .demo/release
```

Nine stages, twenty-three assertions, `evidence.json` written next to the databases. The
script exits `1` if any assertion fails; a passing run prints `DEMONSTRATION PASSED`.

| Stage | Mechanism exercised |
| --- | --- |
| feed v1 | seeded generator, written twice for byte comparison |
| SIGKILL mid-batch | `python -m dip.chaos`, batch written but not committed |
| recovery run | retry from the checkpoint, no duplicate keys |
| repeated execution | watermark covers the feed, nothing extracted |
| verification and reconciliation | `verify` and `reconcile` both pass |
| snapshot | verified backup with manifest |
| feed v2 | incremental delta, killed again, recovered, quarantine replayed |
| restore | v1 snapshot restored into a second database |
| restart from the restore | restored copy resumes the delta and converges |

The interesting number is the last one: the restored copy extracts the rows *after the
snapshot's checkpoint* (66 in the default run), not the whole feed (458), and ends in the
same state as the live warehouse.

## 5. Reconciliation gate

Before publishing numbers from a warehouse:

```bash
dip verify --db warehouse.db
dip reconcile --db warehouse.db --source-dir data/raw
```

Both exit `0` only when they pass. `reconcile` compares the warehouse with the *source*
and reports per-entity rows, keys, backlog and a projection diff:

| Check | Fails when |
| --- | --- |
| `source_keys_accounted_*` | a source key is in neither the curated table nor the quarantine |
| `no_phantom_keys_*` | a curated key does not exist in the feed |
| `landed_keys_within_feed_*` | the landing zone holds a key the feed no longer has |
| `ledger_matches_landing_*` | the batch ledger and the landing zone disagree |
| `ledger_balanced_*` | a batch's row count is not loaded + quarantined + skipped |
| `checkpoint_within_feed_*` | the watermark sits beyond the newest source position |
| `checkpoint_covers_landed_*` | the watermark is at or beyond a key with no landing record |
| `projection_matches_warehouse_*` | the newest source version of a key differs from the value the warehouse holds |

`backlog_*` is informational: it counts the keys ahead of the checkpoint, so a partial load
explains itself instead of looking like a mismatch.

Reconcile against a quiet pipeline. If a lease is live the report says so, because the
numbers are a point-in-time view.

## 6. Snapshot before anything risky

```bash
dip backup --db warehouse.db --out backups/pre-v3 --label "before feed v3"
```

`backups/pre-v3/` then holds exactly two files: `warehouse.db` (one self-contained file,
checkpointed out of WAL) and `manifest.json` (SHA-256, size, counts, checkpoints, ledger
totals, fence values, verification outcome). `--json` prints the manifest.

Verify a snapshot without restoring it:

```bash
dip backup --db warehouse.db --out /tmp/scratch     # or any earlier snapshot
python - <<'PY'
from dip import backup
print(backup.inspect("backups/pre-v3")["ok"])
PY
```

## 7. Restore

```bash
dip restore --db warehouse.db --from backups/pre-v3
```

What it does, in order:

1. Checks the artifact against its manifest (checksum, size, SQLite integrity, foreign
   keys, counts, checkpoints) and that this release supports
   its schema version. Any mismatch is a refusal - exit `3` - and the target
   is untouched.
2. Refuses to replace a database whose pipeline lease is live - exit `2` - unless
   `--force` is given. The running process holds the old file open, so its work would be
   dropped silently.
3. Copies the artifact next to the target, `fsync`s it, checkpoints the target's own WAL
   into its main file, removes the target's stale `-wal` and `-shm` files, then renames
   the copy into place. The rename is atomic and the directory is `fsync`ed, so a crash at
   any point leaves either the old database or the new one - never a mix.
4. Expires any lease row the snapshot captured (never deletes it, so the fence keeps
   increasing), upgrades the schema if the snapshot is older, and re-runs the checks plus
   `dip verify`.

Restoring into a new path is always safe:

```bash
dip restore --db restored.db --from backups/pre-v3
dip verify --db restored.db
dip run --db restored.db --source-dir data/raw     # resumes from the snapshot's checkpoint
```

### Restoring a corrupted warehouse

If the main file is unreadable, the sidecars are removed and replaced along with it:

```bash
dip restore --db warehouse.db --from backups/pre-v3
```

`dip restore` reports the sidecars it removed. Do not delete `-wal`/`-shm` by hand and do
not restore a main file over a live database: SQLite would replay the old WAL against the
new file.

## 8. Restart matrix

| Situation | Action | Evidence |
| --- | --- | --- |
| process killed mid-batch | re-run the pipeline | `examples/release_demo.py` stage 2-3, `tests/test_recovery.py` |
| process killed after a commit | re-run; the batch is skipped | `tests/test_recovery.py::test_a_kill_after_commit_is_not_reapplied` |
| host rebooted | re-run; the lease expires and is taken over | `docs/operations.md` |
| checkpoint lost | re-run; the ledger refuses a second apply | `dip reset` then `dip run`, then `dip verify` |
| warehouse corrupt or lost | `dip restore` from a snapshot, then re-run | `examples/release_demo.py` stage 8-9 |
| restore, then carry on | run the pipeline on the restored copy | `dip selftest` (`resume_from_restored`) |

## 9. Release checklist

- [ ] `dip selftest` passes on the artifact being released, in a clean virtual environment
- [ ] `python -m pytest` passes on every supported Python version
- [ ] `python examples/release_demo.py` prints `DEMONSTRATION PASSED`
- [ ] `python examples/crash_recovery.py` exits `0`
- [ ] `dip verify` and `dip reconcile` pass on the demonstration warehouse
- [ ] CI is green on the exact commit being released
- [ ] `__version__`, `pyproject.toml` and the changelog agree
- [ ] A snapshot of the demonstration warehouse is attached as evidence

## Exit codes

| Command | `0` | `1` | `2` | `3` |
| --- | --- | --- | --- | --- |
| `run` | success | bad input or unexpected error | pipeline busy, or superseded | - |
| `verify` | all checks pass | a check failed | - | - |
| `reconcile` | reconciled | mismatch | - | - |
| `backup` | snapshot written and verified | cannot read the database, or the snapshot fails verification | - | - |
| `restore` | restored and verified | post-restore check failed | a live lease blocks it | the artifact is not usable |
| `selftest` | passed | failed | - | - |

## Known limits

* Reconciliation is a full-feed scan. For a large table source, push the comparison into
  the source query.
* A restore is offline. There is no online switch-over and no logical replication.
* Snapshots are whole-database copies. There is no incremental or point-in-time backup.
* `--force` exists for an operator who has confirmed the writer is dead. It is never the
  right answer to a busy pipeline that is still working.

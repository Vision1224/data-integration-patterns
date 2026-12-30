# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.1.1] - unreleased

### Fixes

* A source file with no header row (for example a zero-byte export) stops the
  run with an error instead of reporting success with nothing loaded.
* So does an unclosed quote in the header, which turned the whole file into one
  column name.
* A stray quote in a data row that leaves the file invalid CSV, and the row
  looking complete, now stops the run. Before, later rows were dropped without a
  trace. If a later quote is directly followed by a comma or line break (for example
  `6"`, or a quoted value starting with a comma), it can close the stray quote
  into valid CSV, which cannot be detected.
* A timestamp whose UTC offset pushes it outside years 1 to 9999 is quarantined
  instead of stopping the run with `OverflowError`.
* `24:00` is rejected on every Python version. Python 3.14 read it as the next
  day.
* Timestamps before year 1000 are written with four digits on every platform.
* A quarantine listing with a limit of zero returns nothing instead of every row.
* A replayed quarantine row that is rejected again no longer keeps its old
  resolution time and run.

### Packaging

* The license is declared as the SPDX expression `MIT`; building needs
  setuptools 77 or newer.
* Added project links and classifiers, made README links absolute, and left the
  test files out of the source distribution.

## [1.1.0] - 2026-12-28

First published release. The package has carried 1.1.0 since the release checks
were added, so no earlier number was ever published.

### Features

* Incremental CSV to SQLite loading with transform, validation and a quarantine
  that can be replayed.
* One transaction per batch for data, ledger, checkpoint and counters, so a
  killed run resumes without loss or duplicates.
* `dip verify` (internal consistency) and `dip reconcile` (agreement with the feed).
* Verified `dip backup` and `dip restore`, and a `dip selftest` installation check.
* Connection-string parser (`dip.connstr`).
* No runtime dependencies. Python 3.11 or newer.

### Robustness

* Bad input, a missing feed or a file that is not a database gives one `error:`
  line and a non-zero exit.
* Commands that only read or repair no longer create an empty database when the
  path is mistyped.
* A refused restore says which check failed and why.
* `dip backup` and `dip quarantine export` refuse to write over the database
  they are reading, including through links.
* `dip selftest --workdir` refuses a directory that already holds files it would
  write.

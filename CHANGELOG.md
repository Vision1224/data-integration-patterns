# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.0] - not yet released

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

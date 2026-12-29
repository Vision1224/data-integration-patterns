# data-integration-patterns 1.1.0

A small ETL toolkit on Python and SQLite that survives being killed mid-batch,
with checks that prove it: verification, reconciliation against the source,
verified backup and restore, and an installation self-test.

Install from a checkout with `pip install .`, then run `dip selftest`.
Requires Python 3.11 or newer. No runtime dependencies.

# data-integration-patterns 1.1.1

A patch release. Broken input now fails loudly or is quarantined:

- A source file with no header, or with a stray quote that would hide rows, stops
  the run with an error. The one case that cannot be detected is described in the
  changelog.
- Out-of-range timestamps and `24:00` are rejected on every Python version.
- Smaller quarantine and timestamp fixes; see `CHANGELOG.md`.

Install from a checkout with `pip install .`, then run `dip selftest`.
Requires Python 3.11 or newer. No runtime dependencies.

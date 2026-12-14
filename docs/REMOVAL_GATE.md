# Migration code removal gate

Do not remove historical migration code from Taskledger, Releaseledger or
Archledger merely because an equivalent function exists here.

## Current extraction status

- Taskledger's four-step route to layout 7 is implemented, and Taskledger's
  historical mutation/recovery CLI and modules have been removed. Read-only
  format detection and the migration-required handoff remain.
- Ten supplemental Taskledger recovery fixtures are synthetic and document why
  each state cannot be produced naturally. All ten passed, including when loaded
  from the built wheel.
- The built-in catalog covers all 41 Taskledger tags through v0.8.7. The full
  post-removal benchmark passed 41/41; its JSON report and per-tag logs are
  retained in `/tmp/taskledger-41tag-benchmark-0003/`.
- Current Taskledger works without Ledgermigrate installed. Its full suite passed
  1,619 tests. Ledgermigrate's 159 tests and Ruff check/format, mypy, and compileall checks
  passed for this checkout.
- Wheel and sdist build, twine check, offline clean-wheel install, packaged
  resource lookup, and installed-wheel inspect/plan/apply/verify smoke checks
  passed. Evidence is under `/tmp/ledgermigrate-package-0003/`.
- These results satisfy Taskledger's removal gate for this checkout. The
  project-wide v1 release gate remains open because Releaseledger and Archledger
  migration steps are unimplemented. Their source tools are not cleared for
  migration-code removal.
- No version tag, publication, or release approval is authorized by this work.
  For each product, removal requires:

- supported-format inventory with no unexplained historical gap;
- benchmark recipe coverage for every release family that produced each format;
- representative-tag CI green;
- all-supported-tag scheduled benchmark green;
- all special-case migration regression tests moved/recreated here;
- current doctor green after every benchmark migration;
- tested stale-plan, backup, receipt, retry/recovery and ambiguity behavior;
- product doctor has a non-mutating `*_MIGRATION_REQUIRED` handoff;
- product skill/documentation points to `ledgermigrate`;
- no runtime import from product package exists in `ledgermigrate`;
- current-format product use does not require `ledgermigrate` to be installed.

When the gate passes, delete migration commands/modules and their product-local
historical tests in one focused release. Keep tests for migration-required
detection and the handoff message in the product repository.

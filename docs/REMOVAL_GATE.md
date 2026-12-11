# Migration code removal gate

Do not remove historical migration code from Taskledger, Releaseledger or
Archledger merely because an equivalent function exists here.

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

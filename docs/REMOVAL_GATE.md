# Migration code removal gate

Do not remove historical migration code from Taskledger, Releaseledger or
Archledger merely because an equivalent function exists here.

## Current extraction status

- Taskledger's four-step route to layout 7 is implemented, and Taskledger's historical mutation/recovery CLI and modules have been removed. Read-only format detection and the migration-required handoff remain.
- Eleven supplemental Taskledger recovery fixtures are synthetic and document why each state cannot be produced naturally. Their results must be rerun for the exact release candidate.
- The built-in catalog covers all 41 Taskledger tags through v0.8.7. The earlier 41/41 report under `/tmp/taskledger-41tag-benchmark-0003/` is ephemeral historical evidence, not proof for a new candidate. Rerun the full benchmark and retain its JSON report and per-tag logs in durable release or CI storage.
- Current-format Taskledger must work without Ledgermigrate installed. Run and retain the full current Taskledger suite for the exact candidate. Do not hard-code test counts in this gate; attach the candidate's machine-readable test report instead.
- Run the full Ledgermigrate test, lint, format, type, compile, build, install, resource, and CLI smoke gates for the exact candidate. Earlier local evidence under `/tmp/ledgermigrate-package-0003/` is ephemeral and is not candidate evidence. Retain reports and artifact hashes in durable release or CI storage.
- Archledger's config-v10/source-4 project-layout edge is benchmarked against v0.3.1 and v0.3.2. Other Archledger historical formats and the generic umbrella route remain unsupported. Releaseledger config-v1 migration, failed-journal recovery, and separate cleanup are implemented; the historical catalog covers v0.3.0-v0.3.4 migration producers, marks v0.1.0-v0.2.0 record-schema-1 sources unsupported, and marks v0.4.0 onward current, but the historical benchmark and current-doctor evidence have not been run. The project-wide v1 gate remains open, and these source tools are not cleared for migration-code removal.
- No version tag, publication, or release approval is authorized by this work. For each product, removal requires:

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

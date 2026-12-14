This porting map records the source snapshots used to build the MVP and the
current extraction status. Historical transitions must preserve released
behavior, then be validated by the current product doctor.

## Taskledger

Current canonical target in the inspected snapshot:

- storage layout: 7
- record schema: 1
- config version: 3

### Extracted Taskledger support and recovery contract

The provider has implemented the complete route to layout 7:

```text
taskledger:pre-storage-meta -> taskledger:layout-4 -> taskledger:layout-5
  -> taskledger:layout-6 -> taskledger:layout-7
```

The built-in recipes cover the 41 tagged releases from v0.1.0 through v0.8.7:
layout 2 (v0.1.0-v0.1.2), layout 3 (v0.2.0-v0.5.2), two layout-5 topology
families (v0.6.0-v0.6.11), layout 6 (v0.7.0-v0.8.6), and current layout 7
(v0.8.7). The post-removal 41-tag benchmark passed 41/41, with current doctor
validation for migrated projects. The report and per-tag logs are retained in
`/tmp/taskledger-41tag-benchmark-0003/`.

Ten supplemental recovery fixtures are intentionally synthetic because released
versions do not naturally produce interrupted publication, corrupted backups,
ambiguous mixed task ownership, or reviewed event-map v2 inputs. The fixture TOML
records the synthetic reason for every case. The suite covers five apply/resume/
rollback paths and five blocking paths, all with current-doctor or source-integrity
assertions.

Recovery safety contracts:

- Relationship aliases are backfilled only when ownership is unambiguous. Multiple
  candidates block instead of choosing by ordering or timestamp.
- Grouped event attribution is source-fingerprint-bound, records group and map
  provenance, requires exact event coverage, and preserves original event bytes.
  Stale or overlapping decisions block.
- Active-task pointer recovery requires an explicit reviewed clear or UUID rebind.
  Running runs and protected symlink paths block. The transaction journal binds
  exact source/staged pointer bytes to verified runtime backups.
- Apply is journaled. Interrupted publication can resume only while unmanaged
  content remains unchanged. Rollback restores exact source bytes, and a corrupted
  backup blocks rather than risking further mutation.
- Migration completion is not accepted until the current Taskledger doctor reports
  a healthy project.
  Historical Taskledger source migration files from the bootstrap porting map:

```text
taskledger/cli_migrate.py
taskledger/migrations/hooks.py
taskledger/migrations/layout6_attribution.py
taskledger/migrations/layout6_branch_layout.py
taskledger/migrations/layout6_identity_resolution.py
taskledger/migrations/layout6_mount_topology.py
taskledger/migrations/layout6_root_overlay.py
taskledger/migrations/layout6_secondary_merge.py
taskledger/migrations/layout6_to_layout7.py
taskledger/migrations/legacy_project_context.py
taskledger/services/storage_migration.py
taskledger/storage/layout_migration.py
taskledger/storage/layout_migration_apply.py
taskledger/storage/layout_migration_common.py
taskledger/storage/layout_migration_inspection.py
taskledger/storage/migration_quiescence.py
taskledger/storage/migrations.py
taskledger/storage/task_directory_migration.py
```

This is the original source map, not a list of files that should remain in
Taskledger. The historical mutators and their recovery CLI have been removed.
Taskledger retains a stable handoff module and a read-only record-schema scanner.
`migration_quiescence.py` remains only for current-format Ledgercore mount changes.
Post-migration identity-attribution history is read as evidence, not rewritten by
Taskledger. The migrated transition implementations live under
`ledgermigrate/tools/taskledger/migrations/`.
Implemented Taskledger route order:

1. layout 6 -> 7, including the reviewed-attribution fix and correct global
   `task_id="*"` event semantics;
2. layout 5 -> 6 UUID task-directory migration and completed-receipt recovery;
3. layout 4 -> 5/internal canonical migrations;
4. older project/config/storage migrations.

## Releaseledger

Current inspected targets:

- record schema: 2
- config version: 2
- Ledgercore mount layout: 3

Migration code is concentrated in:

```text
releaseledger/migration.py
releaseledger/commands/migrate.py
```

Its main non-migration dependencies are storage config, storage paths, locking,
storage store/health, errors, and the Ledgercore backend. Extract storage-format
parsing and mutation behavior; do not depend on current Releaseledger services
at ledgermigrate runtime.

Current provider status: the Releaseledger detection contract exists, but its
mutating route is unimplemented. Historical benchmark and doctor evidence are
still required before product-side migration code can be removed.

## Archledger

Current inspected targets:

- source schema: 4
- config version: 12
- Ledgercore mount layout: 3

Primary migration files:

```text
archledger/migration.py
archledger/metadata_migration.py
archledger/identity_migration.py
archledger/project_migration.py
archledger/storage_migration.py
archledger/migrations/domain_helpers.py
archledger/migrations/identity_ledgercore.py
archledger/migrations/metadata_versioned.py
archledger/migrations/models.py
archledger/migrations/plan_io.py
archledger/migrations/project_layout.py
archledger/migrations/receipts.py
archledger/migrations/registry.py
archledger/migrations/status.py
archledger/migrations/storage_layout.py
```

Do not collapse metadata, identity, project-layout and storage-layout transitions
into one opaque operation. Replace the bootstrap umbrella step with exact edges
as historical benchmark tags establish producer formats.

Current provider status: the Archledger detection contract exists, but its
mutating route is unimplemented. Historical benchmark and doctor evidence are
still required before product-side migration code can be removed.

## Porting rule

Do not `cp` a whole product package into `ledgermigrate`. Start from the
migration entry point, identify the minimum historical data structures and I/O
primitives it needs, and make those portable. The end state must still work if
`taskledger`, `releaseledger`, and `archledger` are absent from the migration
Python environment.

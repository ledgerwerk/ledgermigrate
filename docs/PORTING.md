# Porting existing migrations

This MVP was prepared from current source snapshots of Ledgercore, Taskledger,
Releaseledger, and Archledger. The objective is behavior-preserving extraction,
followed by deletion of migration code from the product repositories.

## Taskledger

Current canonical target in the inspected snapshot:

- storage layout: 7
- record schema: 1
- config version: 3

Primary source migration files to move/replace:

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

Important non-migration dependencies that must be reduced to portable parsing
or replaced with Ledgercore/generic equivalents include task identity, event
identity history/maps, mixed-layout journals, project binding/config/context,
front matter, events, locks, storage metadata, task-directory provenance, and
recovery transactions.

Port order recommended by risk:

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

## Porting rule

Do not `cp` a whole product package into `ledgermigrate`. Start from the
migration entry point, identify the minimum historical data structures and I/O
primitives it needs, and make those portable. The end state must still work if
`taskledger`, `releaseledger`, and `archledger` are absent from the migration
Python environment.

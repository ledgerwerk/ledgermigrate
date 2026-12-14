# Product integration after migration extraction

The product tools should not depend on `ledgermigrate`. Their doctor/startup
code only needs a stable migration-required diagnostic.

## Taskledger

Taskledger doctor and startup now use a stable, non-mutating handoff for every
supported historical format. The current diagnostic is:

```text
TASKLEDGER_MIGRATION_REQUIRED: Old storage layout N detected. This Taskledger version detects but does not migrate it. Install or upgrade ledgermigrate and run:
  ledgermigrate inspect --tool taskledger --project /path/to/project
  ledgermigrate plan --tool taskledger --project /path/to/project --output /tmp/taskledger-migration.json
  ledgermigrate apply --plan /tmp/taskledger-migration.json
  taskledger doctor
```

Pre-storage-metadata projects use the same commands with a legacy-format
message. Taskledger exposes no historical migrate, recovery, or cleanup commands.
Keep current-format storage topology operations and repairs that are not
historical migrations in Taskledger. Do not make Taskledger depend on the
Ledgermigrate package.

## Releaseledger

Releaseledger currently rejects unsupported config versions while retaining a
large internal migration module. After extraction, old config/storage detection
should return `RELEASELEDGER_MIGRATION_REQUIRED` with the equivalent
`ledgermigrate` commands. Current-format repair operations that are not
historical migrations may remain in Releaseledger.

## Archledger

Archledger currently owns project-layout, storage, identity, metadata and source
schema migrations. After extraction, `archledger doctor` and project-context
loading should distinguish "migration required" from "corrupt current format"
and direct migration-required cases to `ledgermigrate`.

## Skills

Update each product skill with the same rule: when migration-required is
reported, do not search for an internal migrate command; invoke the
`ledgermigrate` workflow and rerun the product doctor.

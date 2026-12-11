# Product integration after migration extraction

The product tools should not depend on `ledgermigrate`. Their doctor/startup
code only needs a stable migration-required diagnostic.

## Taskledger

The inspected doctor currently tells users with an old storage layout to run:

```text
taskledger migrate apply --backup
```

Change that diagnostic after ledgermigrate supports the affected layouts to:

```text
TASKLEDGER_MIGRATION_REQUIRED
Storage layout N requires migration to 7.
Install or upgrade ledgermigrate, then run:
  ledgermigrate inspect --tool taskledger
  ledgermigrate plan --tool taskledger --output /tmp/taskledger-migration.json
  ledgermigrate apply --plan /tmp/taskledger-migration.json
Then rerun:
  taskledger doctor
```

Remove the mutating `taskledger migrate ...` implementation only after the
removal gate passes.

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

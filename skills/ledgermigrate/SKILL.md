---
name: ledgermigrate
description: Inspect, plan, apply, and verify historical Ledgerwerk migrations safely, and develop migration support using historical benchmarks and current tool doctors.
---

# ledgermigrate skill

Use this skill when a Ledgerwerk tool reports that its on-disk format is old,
requires migration, or cannot be opened by the current Taskledger,
Releaseledger, or Archledger.

## Core rule

Do not manually edit historical ledger files to make the current tool accept
them. Do not ask the current product tool to migrate them. Migration ownership
belongs to `ledgermigrate`.

## Normal migration workflow

1. Identify the owning tool from the diagnostic: `taskledger`, `releaseledger`,
   or `archledger`.
2. Inspect without mutation:

   ```bash
   ledgermigrate --json inspect --tool TOOL --project PROJECT
   ```

3. Generate a plan and save it:

   ```bash
   ledgermigrate --json plan --tool TOOL --project PROJECT \
     --output /tmp/TOOL-migration-plan.json
   ```

4. Read every blocker. If the plan says a migration step is unimplemented, do
   not improvise; report the exact step ID. If attribution is ambiguous, inspect
   the candidate provenance and prepare the explicit reviewed mapping requested
   by the migration.
5. Apply only the exact reviewed plan:

   ```bash
   ledgermigrate --json apply --plan /tmp/TOOL-migration-plan.json
   ```

6. If apply reports a stale plan, regenerate the plan. Never bypass source
   fingerprint checks.
7. Verify the migration tool's view:

   ```bash
   ledgermigrate --json verify --tool TOOL --project PROJECT
   ```

8. Run the current owning tool's doctor. This is mandatory:

   ```bash
   taskledger --json doctor
   releaseledger --json doctor
   archledger --json doctor
   ```

   Run only the doctor matching the migrated ledger.

## Safety rules

- `inspect` and `plan` must be read-only with respect to ledger state.
- Never delete migration backups or receipts while investigating a failure.
- Never choose among ambiguous task/event/snapshot owners by ordering, timestamp
  proximity, or intuition alone.
- Preserve global/sentinel records according to the historical format. In
  Taskledger, `task_id = "*"` can represent a global event and must not be forced
  into a task UUID mapping.
- If a migration is interrupted, inspect the receipt/journal/recovery state
  before rerunning apply.
- Keep source repositories and benchmark fixtures unmodified except through the
  migration command being tested.

## Current Taskledger provider support

Taskledger migrates through the implemented route from pre-storage metadata to
layout 4, then layouts 4, 5, and 6 to current layout 7. The built-in catalog
classifies all 41 local Taskledger tags from v0.1.0 through v0.8.7. The latest
post-removal tag benchmark passed 41/41; its report and logs are retained under
`/tmp/taskledger-41tag-benchmark-0003/`. Re-run the full benchmark for each
candidate. Classification alone is not a passing benchmark result.

The recovery suite supplements historical release-tag benchmarks with eleven
synthetic cases. Each case documents why the state is synthetic. These cases do not
expand historical release coverage. Review source-byte, receipt, identity,
relationship, pointer, doctor, and blocker assertions before changing recovery
behavior.

Layout 7 also requires valid Ledgercore binding markers for every actual declared
mount. Logical aliases are not separate ownership claims. Completed-receipt repair
may initialize only missing markers after same-plan receipt, journal, backup, and
published-root checks. It must not recopy task data. Do not direct operators to
migration CLI. Taskledger now reports `TASKLEDGER_MIGRATION_REQUIRED` and
hands the project to Ledgermigrate.

If original backup evidence has drifted or an empty backup path is missing, never rewrite
its hash or bypass strict same-plan repair. Use `ledgermigrate recovery-plan` to create a
separate content-bound plan. Review the drift, journal evidence for missing empty roots,
fresh snapshots, marker actions, and any derived-index mtime repair. The live recovery
plan requires explicit approval before `apply-recovery`; `--accept-backup-drift` is an
additional acknowledgement, not evidence that old backup bytes were recovered. Recovery
must preserve original receipts, migration journal, backups, task records, and source.
After success, rerunning `recovery-plan` must report `status: current`; applying
that no-op plan must return `already_recovered` without creating another
snapshot or journal.

Archledger supports only `archledger:project-layout-v10-source-4` to
`archledger:config-12-layout-3-source-4`, benchmarked from tags v0.3.1 and
v0.3.2. Current doctor, strict check, and strict build passed for both. Earlier
Archledger formats and the generic umbrella migration remain unsupported. Do not
describe the provider as supporting all Archledger migrations.
Releaseledger remains detection-only and has no mutating migration route.

## When working on ledgermigrate itself

Read `AGENTS.md` first. Migration development is benchmark-first:

1. checkout the real historical tag using the benchmark runner;
2. let that binary create the data;
3. observe the unsupported/failing migration;
4. port the exact migration step into `ledgermigrate`;
5. migrate;
6. validate with the current product doctor;
7. add semantic assertions;
8. repeat for every relevant release family.

Useful commands:

```bash
ledgermigrate providers
ledgermigrate benchmark tags --tool taskledger --repo ../taskledger
ledgermigrate benchmark run --tool taskledger --repo ../taskledger \
  --validator-repo ../taskledger --tag TAG --keep

ledgermigrate benchmark recovery --tool taskledger --validator-repo ../taskledger \
  --wheelhouse "$WHEELHOUSE" --work-root /tmp/taskledger-recovery --json
```

Do not add separately installed migration plugins. Taskledger, Releaseledger and
Archledger migrations all ship in the `ledgermigrate` distribution.

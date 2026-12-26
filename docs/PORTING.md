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

Eleven supplemental recovery fixtures are intentionally synthetic because released
Taskledger versions do not naturally produce interrupted publication, corrupted
backups, ambiguous mixed task ownership, reviewed event-map v2 inputs, or completed
migrations missing secondary mount bindings. The fixture TOML records the reason for
each case. Six fixtures exercise apply, resume, rollback, or completed-receipt repair;
five exercise blocking paths. These scenarios supplement safety coverage and do not
count as historical release-tag coverage. The historical benchmark remains the
separate evidence for formats produced by released versions.

The layout-6 empty-shell regression is separate synthetic coverage: the source has
a completed v5-to-v6 receipt and a verified UUID owner, but no released producer
of later empty alias shells is established. It is not historical tag coverage.

### Ledgercore mount ownership invariant

A healthy Taskledger layout 7 project must validate every actual Ledgercore-declared
mount binding. Binding markers record the project UUID, tool, layout, mount identity,
and storage class. Taskledger logical aliases do not create additional ownership
claims. In particular, aliases that share a physical root must not receive conflicting
markers. Verification is read-only. Migration preserves valid markers, initializes
missing markers only on roots published by the reviewed transaction, and blocks on
mismatched ownership.

For an already-completed migration, recovery requires the same reviewed plan and
matching complete provider receipt, journal, source fingerprint, published-root
ownership, and verified physical-backup evidence. It initializes only missing
markers, writes separate recovery evidence, and never recopies task data. A repeated
apply is a no-op.

When original backup checks fail, use the separate `recovery-plan` workflow rather than
weakening same-plan repair. The plan reports physical backup drift, accepts a missing
backup path as empty only when the migration journal records the empty-tree digest,
binds current mount fingerprints, and includes separate snapshots before repair. It may
repair only missing owned bindings and task-index `mtime_ns` fields whose task paths and
sizes still validate. Review and approve the generated recovery plan before applying it;
`--accept-backup-drift` explicitly acknowledges the recorded discrepancy but does not
bless old hashes or recover missing bytes. The recovery journal is separate, and original
receipts, migration journal, backups, task content, and source remain unchanged.

Recovery safety contracts:

- A complete layout-5-to-6 receipt may leave numeric task-path shells after the
  UUID owner was moved. Accept a shell only when it is a non-symlink directory
  tree with no payload, the receipt claims that exact legacy ID, and the UUID
  owner record is present and non-conflicting. The content-bound plan records
  the shell, receipt, and owner hashes; apply rechecks them. The shell is
  excluded from layout-7 tasks but retained in the pre-migration backup. Any
  payload, unsafe entry, or conflicting owner remains blocked. An accepted
  empty shell needs no attribution decision.
- Relationship aliases are backfilled only when ownership is unambiguous. Multiple
  candidates block instead of choosing by ordering or timestamp.
- Grouped event attribution is source-fingerprint-bound, records group and map
  provenance, requires exact event coverage, and preserves original event bytes.
  Stale or overlapping decisions block.
- Workspace-snapshot owner conflicts require an explicit `workspace_snapshots[]`
  decision in a reviewed attribution map. Write the template outside managed mounts:
  `ledgermigrate attribution-template --tool taskledger --project PROJECT --output PATH`.
  Fill `task_uuid` only with a listed candidate, then replan using
  `ledgermigrate plan --tool taskledger --project PROJECT --input-file attribution_map=PATH`.
  Review the blocker-free plan and apply that exact plan file with
  `ledgermigrate apply --plan PLAN_PATH`, then run
  `ledgermigrate verify --tool taskledger --project PROJECT`. The decision binds the
  source fingerprint, ledger reference, relative path, source hash, and candidate UUID.
  Missing, stale, and non-candidate decisions remain blockers. Apply records the selected
  owner and review basis while copying snapshot bytes unchanged.
- Layout-5 checkout locks are read from authoritative runtime lock files. A nonempty
  `active_locks.json` is only a derived-index warning. Generate a source-bound
  review template with `ledgermigrate lock-resolution-template`, passing
  `--tool taskledger`, `--project PROJECT`, and `--output PATH`.
  stopped. Only an expired lock paired with the latest running implementation can
  be reviewed. Confirm that the holder is inactive and implementation is complete,
  then provide concrete activity-check evidence, reviewer, timestamp, and reason.
  Replan with `--input-file lock_resolution=PATH`. Active or malformed locks remain
  blockers. Apply archives the exact lock bytes under the migration data mount and
  removes the lock from the active runtime path. Inspect the plan and archive
  evidence before applying.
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

Current provider status: the config-v1 + `.releaseledger` route to canonical config-2, Ledgercore layout-3, record-schema-2 storage is implemented. Migration preserves the legacy source and records inventory, bindings, and journal evidence. Failed schema-2 journal reconciliation is a separate workflow, and source cleanup requires its own confirmed, backed-up plan. The historical catalog covers v0.3.0-v0.3.4 as migration producers, marks v0.1.0-v0.2.0 record-schema-1 sources explicitly unsupported, and identifies v0.4.0 onward as current-format producers. Full historical benchmarks and current-doctor validation remain outstanding.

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

Current provider status: the exact `archledger:project-layout-v10-source-4` to `archledger:config-12-layout-3-source-4` edge is implemented and benchmarked against v0.3.1 and v0.3.2, with current doctor, strict check, and strict build passing. Earlier config formats and the generic umbrella route remain unsupported. This is not complete Archledger historical coverage and does not clear product migration code for removal.

The v10 route validates Ledgercore schema-2 migration journals using item-level tool, mount, path, and binding evidence. Proven foreign failed history is preserved byte-for-byte, recorded with per-journal hashes and a journal-set digest in the plan and provider receipt, and revalidated before apply. Mixed, malformed, Archledger-owned, or overlapping history remains blocked. Releaseledger journal recovery is separate and is not performed by this provider.

The migration explicitly ensures `data/records/` exists for zero-record sources. Stage validation, post-activation validation, and provider-local verification require the current runtime's data directories, including the configured Arc42 sections directory when enabled. Zero-record source and placeholder-destination regressions live in `tests/test_archledger_project_layout_apply.py`; the historical benchmark remains record-bearing for its semantic preservation assertions.

## Porting rule

Do not `cp` a whole product package into `ledgermigrate`. Start from the
migration entry point, identify the minimum historical data structures and I/O
primitives it needs, and make those portable. The end state must still work if
`taskledger`, `releaseledger`, and `archledger` are absent from the migration
Python environment.

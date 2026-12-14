# AGENTS.md — ledgermigrate

## Mission

`ledgermigrate` owns historical compatibility for Ledgerwerk tools. The first
supported tools are **Taskledger**, **Releaseledger**, and **Archledger**.
The project exists so those tools can eventually delete all historical
migration code and focus only on their current canonical formats.

A migration is not complete because files moved or a command returned zero. A
migration is complete only when historical software produced the source state,
current `ledgermigrate` migrated it, and the **current version of the owning
tool validates it with `doctor`**.

## Non-negotiable architecture rules

1. **One distribution.** Everything ships in the `ledgermigrate` wheel. Do not
   create separately installed Taskledger/Releaseledger/Archledger migration
   plugins.
2. **No `src/` layer.** Python packages live directly under `ledgermigrate/`.
3. **Dynamic versioning.** Keep `dynamic = ["version"]` and `setuptools_scm`.
   Never hand-edit a package version constant.
4. **No runtime product imports.** Production code in this repo must not import
   `taskledger`, `releaseledger`, or `archledger`. After extraction those
   packages must be removable from a migration environment. Tests/benchmarks
   may execute historical/current binaries in subprocesses.
5. **Ledgercore is the shared primitive boundary.** Reuse stable Ledgercore
   manifest, path, transaction, fingerprint, and atomic-I/O APIs where suitable.
   Do not copy generic Ledgercore functionality into every provider.
6. **No automatic guessing.** If historical ownership or identity is ambiguous,
   produce a blocker plus an explicit reviewed-attribution input. Never select a
   candidate merely because it sorts first or is newest.
7. **Plan before apply.** Every mutating migration must have deterministic
   inspection, a content-bound plan ID, stale-plan rejection, backup policy,
   apply, and post-apply verification.
8. **Preserve evidence.** Do not rewrite historical event bytes or discard old
   records merely to make validation pass. When reinterpretation is required,
   record provenance/attribution in a receipt or sidecar.
9. **Idempotency is required.** Re-running inspect/plan/verify after success must
   report current/up-to-date state. Re-running apply must be a no-op or a clear
   already-applied result, not duplicate mutations.
10. **Doctor is the release gate.** Provider-local checks are useful but do not
    replace the current tool's doctor in historical benchmarks.

## Repository map

```text
ledgermigrate/
  cli.py                 # public CLI only
  engine.py              # generic detect/plan/apply/verify orchestration
  models.py              # stable data contracts
  fingerprints.py        # content-bound source fingerprints
  receipts.py            # migration receipt primitives
  registry.py            # built-in provider registration
  tools/
    taskledger/
      provider.py
      migrations/        # ALL Taskledger historical transforms end here
    releaseledger/
      provider.py
      migrations/        # ALL Releaseledger historical transforms end here
    archledger/
      provider.py
      migrations/        # ALL Archledger historical transforms end here
  benchmark/
    runner.py             # git worktree + venv + scenario + migrate + doctor
    recipes.py            # declarative version-range recipe loading
benchmarks/
  taskledger.toml
  releaseledger.toml
  archledger.toml
skills/ledgermigrate/SKILL.md
tests/
```

Keep tool-specific logic below `ledgermigrate/tools/<tool>/`. If generic engine
code starts checking `if tool == "taskledger"`, stop and move that behavior
into the provider.

## Current canonical targets at bootstrap

These constants were derived from the source snapshots used to create this MVP
and must be updated only with tests when upstream canonical formats change:

- Taskledger: storage layout **7**, record schema **1**, canonical config version
  **3**.
- Releaseledger: record schema **2**, canonical config version **2**, Ledgercore
  project/mount layout **3**.
- Archledger: source schema **4**, stable config version **12** (current runtime
  also accepts canonical 11/12 during transition), Ledgercore project/mount
  layout **3**.

Do not infer that a product package version uniquely identifies an on-disk
format. Detect the format from storage.

## Required workflow for adding one migration version

For every historical format transition, work in this order:

### 1. Identify real producers

Find the git tag(s) that actually produced the format. Read the historical
source at those tags. Do not fabricate the source shape from memory or from the
current parser.

Record the version range in `benchmarks/<tool>.toml`. If CLI syntax changed,
add a new recipe range rather than branching on versions in benchmark Python.

### 2. Make the old release create the fixture

Use the benchmark lab so the tagged release itself initializes the project and
creates representative records. At minimum create one domain object, but prefer
multiple states when the release supports them.

For Taskledger, progressively cover:

- initialized empty ledger;
- one task;
- multiple tasks;
- task lifecycle state that existed in that release;
- events/logs;
- reservations/tombstones/deletions when supported;
- snapshots/runtime state when supported;
- multi-ledger/branch storage when supported.

For Releaseledger, progressively cover:

- initialized ledger;
- release record;
- at least one entry;
- release-chain metadata/history;
- audit/versioning metadata when supported.

For Archledger, progressively cover:

- initialized project;
- canonical section/profile data;
- at least one record;
- source schema/config variants;
- IDs/metadata/storage layouts that had dedicated migrations.

Keep generated workspaces only for debugging. The authoritative regression is
the recipe + historical tag, not a hand-maintained imitation fixture.

### 3. Add a failing benchmark first

Run:

```bash
ledgermigrate benchmark run --tool TOOL --repo ../TOOL \
  --validator-repo ../TOOL --tag TAG --keep
```

The expected first failure should clearly identify an unsupported migration
step. If fixture creation itself fails, fix the historical recipe before
writing migration code.

### 4. Port behavior, do not redesign it yet

Locate the corresponding migration in the current source tool. Port the
minimum behavior needed into `ledgermigrate/tools/<tool>/migrations/`.
Remove product-package imports by extracting only the stable data parsing and
mutation code required by the migration. Prefer small local data structures and
Ledgercore primitives over copying the current product runtime wholesale.

Preserve:

- source-version detection;
- blockers and error codes where useful;
- backup semantics;
- transaction/journal semantics;
- content fingerprints;
- plan IDs and stale-plan behavior;
- recovery semantics;
- attribution receipts;
- postconditions.

Do **not** preserve accidental coupling to the current product package.

### 5. Register one explicit step

A migration step must declare a stable ID, source format, target format,
description, implementation status, and mutating function. Keep transitions
small enough that a failed benchmark identifies a specific boundary.

Example conceptual graph:

```text
legacy-A -> legacy-B -> canonical-N-1 -> canonical-N
```

The CLI may present this to the user as “historical -> current”, but internally
the plan must list each exact step.

### 6. Verify safety properties

Add unit/integration tests for:

- deterministic plan ID;
- source fingerprint change => stale plan rejected;
- no mutation during inspect/plan;
- backup created before mutation;
- interrupted apply is recoverable or explicitly non-started;
- repeat apply is safe;
- ambiguous attribution blocks;
- reviewed attribution is exact and source-bound;
- source bytes/evidence preservation where required;
- target format detection after apply.

### 7. Run the current doctor

The historical benchmark is not green until the current tool's doctor exits
successfully and its structured result reports a healthy project.
Use a validator environment installed from `--validator-repo`, never the old
release's doctor.

### 8. Add semantic assertions

Doctor checks structural/current validity. Add benchmark assertions for facts
that must survive migration: object counts, known titles/IDs, release entries,
record bodies, event counts, or other stable meaning.

### 9. Expand the tag range

Run all tags that share the same persisted format. If a patch release changes
storage or initialization behavior, split the recipe range and document why.

## Benchmark policy

### Local checkouts only by default

The benchmark runner operates on a local git repository and uses `git worktree`
to check out tags. It must not depend on network availability during the test.
CI may prepare repositories beforehand.

### Python compatibility

Old tags may not install on the newest Python. Treat that as a benchmark
infrastructure result, not a migration failure. Add an explicit per-version
Python override/runner when needed; do not modify the historical source just to
make it install.

### Hermetic dependency installation

`benchmark run` and `benchmark all` require `--wheelhouse PATH`. Both the
historical worktree and current validator are installed with
`pip --no-index --find-links PATH`. The wheelhouse must already contain their
runtime and build dependencies. Benchmark installs never fall back to a package
index.

Use repeatable `--python-for VERSION_SPECIFIER=EXECUTABLE` mappings to select a
historical interpreter by release tag. Overlapping mappings are rejected. A tag
without a matching mapping uses the interpreter running the CLI. An unavailable
configured interpreter is reported as `infrastructure_unsupported`.

### Every release vs format representatives

The runner must support every tag. Normal CI may test representative tags per
persisted format for speed; scheduled/full CI should test all supported release
tags. Never drop a tag silently. Unsupported historical releases need a
machine-readable reason.

### Readio/ttsforge-style pathological states

If a state can be produced by a released version, reproduce it via the released
version. If it cannot be produced naturally (partial write, interrupted
migration, hand-corrupted legacy state), keep an explicit synthetic regression
fixture/test and state why it is synthetic.

## Ambiguous historical attribution

When multiple modern identities can claim one legacy alias/event/snapshot:

1. inspection must identify the exact source record (path plus event ID/line or
   another stable selector);
2. include candidate provenance;
3. emit a reviewed-attribution template;
4. require the reviewed decision to be bound to the exact source fingerprint;
5. regenerate the migration plan after the decision;
6. reject the previous plan ID;
7. preserve the original historical bytes where possible;
8. record the decision in the migration receipt.

Global/sentinel records must be modeled explicitly. For example, Taskledger
historically permits global events with `task_id = "*"`; such records must not
be forced through task UUID attribution.

## Source-tool integration contract

After extraction, Taskledger/Releaseledger/Archledger doctors must **detect but
never migrate** old formats. The preferred diagnostic shape is:

```text
CODE: <TOOL>_MIGRATION_REQUIRED
Old storage format detected.
Install/upgrade ledgermigrate and run:
  ledgermigrate inspect --tool <tool>
  ledgermigrate plan --tool <tool> --output /tmp/<tool>-migration.json
  ledgermigrate apply --plan /tmp/<tool>-migration.json
Then rerun:
  <tool> doctor
```

Do not make the product tool depend on `ledgermigrate`; the message is a loose
CLI contract. This avoids a dependency cycle and keeps normal installs small.

Update each product's skill so an LLM follows that handoff instead of searching
for removed `migrate` commands.

## Removal gate for each source tool

Migration code may be deleted from a source tool only when all are true:

1. Every supported historical on-disk format has a `ledgermigrate` route.
2. Historical benchmark coverage exists for every migration-producing release
   family and full-tag runs show no unexplained failures.
3. Current `doctor` succeeds after each supported migration.
4. Existing special-case regression fixtures have moved or been recreated in
   `ledgermigrate`.
5. Migration documentation and skill instructions point to `ledgermigrate`.
6. Product CLI migration commands are removed or replaced by a non-mutating
   compatibility message for one deprecation release, as chosen by maintainers.
7. Product runtime contains no historical mutation code.
8. A clean current-format project still works with `ledgermigrate` absent.

## Existing migration inventory to port

The source snapshots used for this MVP contain approximately:

- Taskledger: ~11.5k lines across layout/storage/task-directory migration code.
  Important clusters include `migrations/layout6_to_layout7.py`, the
  `layout6_*` helpers, `storage/task_directory_migration.py`,
  `storage/migrations.py`, storage-layout planning/apply modules, and recovery
  attribution/history helpers.
- Releaseledger: ~7.4k lines centered on `releaseledger/migration.py` plus
  `commands/migrate.py`, with dependencies on storage config/paths/locking,
  Ledgercore binding, and storage health.
- Archledger: ~3.8k migration-focused lines across `archledger/migrations/`,
  project/storage/identity/metadata migration modules, with dependencies on
  config parsing/rendering, IDs, project manifests, source-state, and
  Ledgercore binding.

`docs/PORTING.md` contains the concrete source-to-destination map.

## Commands agents should run frequently

```bash
python -m pytest -q
python -m ruff check .
python -m mypy ledgermigrate
python -m compileall -q ledgermigrate
ledgermigrate providers
ledgermigrate inspect --tool taskledger --project FIXTURE
ledgermigrate plan --tool taskledger --project FIXTURE
```

For benchmark work:

```bash
WHEELHOUSE=/path/to/prepared-wheelhouse
ledgermigrate benchmark tags --tool taskledger --repo ../taskledger --json
ledgermigrate benchmark all --tool taskledger --repo ../taskledger \
  --validator-repo ../taskledger --wheelhouse "$WHEELHOUSE"
ledgermigrate benchmark run --tool taskledger --repo ../taskledger \
  --validator-repo ../taskledger --tag TAG --wheelhouse "$WHEELHOUSE" --keep
```

Use repeated `--python-for VERSION_SPECIFIER=EXECUTABLE` options when old tags
need a different interpreter. Built-in recipes and tag policies live in package
resources and are mirrored in `benchmarks/`; `--recipes PATH` remains an explicit
override.

## Definition of done for the project MVP -> v1 transition

The first release suitable for deleting migration code from the three products
must migrate all declared supported formats for Taskledger, Releaseledger and
Archledger, pass current doctors, retain audited receipts/backups, and have a
full historical tag benchmark report with no unexplained gap.

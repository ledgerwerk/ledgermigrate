# ledgermigrate

`ledgermigrate` is the standalone migration boundary for Ledgerwerk projects.
It is intended to become the **only package that contains historical migration
code** for Taskledger, Releaseledger and Archledger.

The current ledger tools should eventually do only two things when they see an
old on-disk format:

1. report that migration is required;
2. tell the operator/agent to install or upgrade `ledgermigrate` and run it.

They must not mutate old storage themselves.

## Current support boundary

Taskledger migrates its declared historical routes. Releaseledger has no mutating route. Archledger migrates only `archledger:project-layout-v10-source-4` to `archledger:config-12-layout-3-source-4`, benchmarked against v0.3.1 and v0.3.2. Older Archledger formats and the generic umbrella migration remain unsupported. This is not full Archledger historical coverage or project-wide v1 completion.

## MVP scope

This bootstrap repository provides:

- one installable distribution and one CLI: `ledgermigrate`;
- no `src/` directory;
- VCS-derived dynamic versioning via `setuptools_scm`;
- built-in providers for `taskledger`, `releaseledger`, and `archledger`;
- format detection without importing those three packages;
- deterministic `inspect` and `plan` output;
- source fingerprints and stale-plan rejection primitives;
- a provider/step API for porting historical migrations into this repository;
- a benchmark lab that checks out real historical tags in local git worktrees,
  lets the old binary create data, migrates with current `ledgermigrate`, and
  validates with the current ledger tool's `doctor` command;
- `skills/ledgermigrate/SKILL.md` for LLM operators;
- `AGENTS.md` for coding agents adding migration versions and benchmarks.

Taskledger historical routes are implemented as four explicit transitions: pre-storage metadata to layout 4, layout 4 to 5, layout 5 to 6, and layout 6 to 7. Releaseledger remains detection and planning only. Archledger's exact config-v10/source-4 project-layout edge is implemented; its other historical transitions remain unsupported.

## Supported Taskledger formats

| Historical producer tags | Detected source format             | Route status          |
| ------------------------ | ---------------------------------- | --------------------- |
| v0.1.0-v0.1.2            | layout 2                           | Implemented           |
| v0.2.0-v0.5.2            | layout 3                           | Implemented           |
| v0.6.0-v0.6.3            | layout 5, data/index-only topology | Implemented           |
| v0.6.4-v0.6.11           | layout 5                           | Implemented           |
| v0.7.0-v0.8.6            | layout 6                           | Implemented           |
| v0.8.7                   | layout 7, current                  | No migration required |

The built-in catalog classifies 41 Taskledger tags from v0.1.0 through v0.8.7.
A previous checkout reported 41/41, with its JSON report and logs under `/tmp/taskledger-41tag-benchmark-0003/`. That temporary evidence is not a release-candidate result. Re-run the benchmark for each candidate and retain the report and logs in durable release or CI storage; tag classification alone is not evidence of a passing run.

## Install

```bash
python -m pip install -e ".[dev]"
ledgermigrate --help
```

Ledgermigrate requires Python 3.11 or newer. If Taskledger runs on Python 3.10, install and run Ledgermigrate from a separate Python 3.11+ migration environment. Ledgermigrate does not need to be installed in Taskledger's runtime environment.
Dynamic versions are derived from git tags. The source archive has a
`0.0.0` fallback only so a bootstrap zip can still be installed before it is
committed to a git repository.

## Normal operator flow

```bash
ledgermigrate inspect --tool taskledger --project /path/to/project
ledgermigrate plan --tool taskledger --project /path/to/project --output /tmp/plan.json
ledgermigrate apply --plan /tmp/plan.json
ledgermigrate verify --tool taskledger --project /path/to/project
taskledger doctor
```

`ledgermigrate verify` checks migration-format state locally. It does not run the current product's health checks. `taskledger doctor` is the authoritative current-product health gate and must pass after migration.

`apply` refuses an unimplemented step and refuses a stale plan whose source
fingerprint no longer matches the project.

## Benchmark flow

The benchmark uses **local repositories**, not network clones. The old release is
installed from a detached git worktree and creates the historical fixture.
Dependency installation is hermetic: both the historical source and current
validator are installed with `pip --no-index --find-links WHEELHOUSE`. Prepare a
wheelhouse containing their runtime and build dependencies before running a case.

```bash
WHEELHOUSE=/path/to/prepared-wheelhouse
ledgermigrate benchmark tags --tool taskledger --repo ../taskledger --json
ledgermigrate benchmark all --tool taskledger --repo ../taskledger \
  --validator-repo ../taskledger --wheelhouse "$WHEELHOUSE"

ledgermigrate benchmark run \
  --tool taskledger \
  --repo ../taskledger \
  --validator-repo ../taskledger \
  --tag v0.8.0 \
  --wheelhouse "$WHEELHOUSE" \
  --keep
```

Built-in recipes and tag policies ship as package resources. `--recipes PATH`
selects an explicit catalog override. `benchmark tags --json` reports each tag's
`migrate`, `current`, `unsupported`, or `infrastructure_unsupported` policy.
`benchmark all` records every local tag, treats current tags as successful
no-ops, and exits nonzero for unsupported, unclassified, or failed tags.

For historical Python compatibility, repeat `--python-for` mappings as
`PEP440_SPECIFIER=EXECUTABLE`, for example:

```bash
--python-for ">=0.6,<0.7=/opt/python3.10/bin/python"
```

A tag matching more than one mapping is an error. Tags with no mapping use the
interpreter running the benchmark CLI. A configured executable that is missing
is reported as `infrastructure_unsupported`, not as a migration failure.

A benchmark case is successful only when:

1. the tagged historical tool installs from the prepared wheelhouse;
2. its configured scenario creates a real project;
3. current `ledgermigrate` reaches the current canonical format;
4. the current tool's `doctor` exits successfully and reports a healthy
   JSON result;
5. optional semantic assertions pass.

Recipe version ranges and tag classifications live in the built-in TOML catalogs
and are mirrored under `benchmarks/` for review. Version-specific command changes
are encoded there rather than hidden in Python conditionals.

Recipes may include `plan_inputs` for explicit, reviewed migration decisions and
`extra_packages` for historical runtime dependencies missing from release
metadata. Extra packages are installed only from the prepared wheelhouse.

### Taskledger mount bindings

Layout 7 is healthy only when every actual Ledgercore-declared mount has a valid
binding marker for the project, tool, layout, mount identity, and storage class.
Taskledger logical aliases are not separate ownership declarations. Aliases sharing
a physical root must not get conflicting markers. Verification is read-only.
Migration preserves valid markers, stages missing markers only for roots published
by the reviewed transaction, and blocks on mismatched ownership.

A completed migration may repair only missing markers through the same reviewed
plan after matching receipt, journal, source fingerprint, published-root, and
physical-backup evidence are validated. Repair is separately journaled, does not
recopy task data, and is idempotent.

If original backup evidence has drifted or an empty backup path is missing, do not
rewrite its recorded hash or bypass strict same-plan repair. Generate and review a
separate recovery plan before applying it:

```bash
ledgermigrate recovery-plan \
  --migration-plan /tmp/taskledger-migration.json \
  --output /tmp/taskledger-recovery.json

# After explicit approval of that plan:
ledgermigrate apply-recovery \
  --plan /tmp/taskledger-recovery.json \
  --migration-plan /tmp/taskledger-migration.json \
  --accept-backup-drift
```

The recovery plan records backup drift, accepts missing backups only when the original
journal proves those roots were empty, and snapshots current published roots before
repair. It repairs only missing owned bindings and verifiable task-index mtime metadata.
`--accept-backup-drift` acknowledges the discrepancy. It does not bless old hashes or
recover missing bytes. Original receipts, migration journal, backups, task records, and
the legacy source remain unchanged.
After success, rerunning `recovery-plan` reports `status: current`; applying
that no-op plan returns `already_recovered` without creating another snapshot
or journal.

### Taskledger recovery fixtures

The recovery suite adds eleven explicitly synthetic cases for interrupted and
pathological states that released Taskledger versions do not naturally create.
These fixtures complement the historical tag benchmark but do not increase its
release coverage. Each fixture records why it is synthetic. Successful cases
assert current Taskledger doctor health and semantic preservation; the completed-
receipt case also runs `ledgermigrate verify`, `taskledger storage validate`, and
an idempotent same-plan reapply. Blocking cases assert that source mounts remain
unchanged.

```bash
ledgermigrate benchmark recovery --tool taskledger \
  --validator-repo ../taskledger --wheelhouse "$WHEELHOUSE" \
  --work-root /tmp/taskledger-recovery --json
```

## Archledger migration verification

The config-v10/source-4 migration classifies failed Ledgercore journals from schema-2 item ownership and storage bindings. Proven Releaseledger or Taskledger history is recorded with per-file hashes and a deterministic journal-set digest in the plan and provider receipt. Those journals remain byte-for-byte unchanged. Malformed, mixed, Archledger-owned, or overlapping history remains blocked for review; this does not implement Releaseledger recovery.

The migration creates the required canonical `data/records/` directory even when the source has no records. Local verification also requires the runtime directories configured by the current Archledger config, including the Arc42 sections directory when enabled. The zero-record case is covered by apply regressions in `tests/test_archledger_project_layout_apply.py` in both absent-destination and placeholder-destination states.

After migrating an Archledger project, run the current product checks:

```bash
ledgermigrate verify --tool archledger --project PROJECT
archledger --json doctor
archledger --json check --strict
archledger --json source snapshot --reason ledgermigrate-v10-migration
archledger --json build --strict
```

## Target ownership boundary

Runtime imports from `taskledger`, `releaseledger`, or `archledger` are
forbidden. `ledgermigrate` may depend on Ledgercore because Ledgercore is the
shared storage primitive layer, but migrations for the three product ledgers
must live in this repository.

See `docs/ARCHITECTURE.md`, `docs/PORTING.md`, and `docs/REMOVAL_GATE.md`.

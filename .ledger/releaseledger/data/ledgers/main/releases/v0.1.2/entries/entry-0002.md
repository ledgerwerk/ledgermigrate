---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0002
release_version: v0.1.2
kind: added
summary: Added migration of legacy Releaseledger projects with journal recovery and
  receipt-bound source cleanup
status: accepted
audience: null
scopes: []
source_refs:
- git:ac5e71c9ab060bcf08b3545a5e743346fd86ba691b4005da5582dc1c807670d0
paths:
- benchmarks/releaseledger.toml
- docs/ARCHITECTURE.md
- docs/PORTING.md
- docs/REMOVAL_GATE.md
- ledgermigrate/benchmark/data/releaseledger.toml
- ledgermigrate/cleanup.py
- ledgermigrate/cli.py
- ledgermigrate/provider.py
- ledgermigrate/tools/archledger/provider.py
- ledgermigrate/tools/releaseledger/context.py
- ledgermigrate/tools/releaseledger/inventory.py
- ledgermigrate/tools/releaseledger/journal.py
- ledgermigrate/tools/releaseledger/legacy_config.py
- ledgermigrate/tools/releaseledger/migrations/__init__.py
- ledgermigrate/tools/releaseledger/migrations/legacy_to_current.py
- ledgermigrate/tools/releaseledger/provider.py
- ledgermigrate/tools/taskledger/migrations/layout6_primary.py
- tests/test_releaseledger_journal_recovery.py
- tests/test_releaseledger_migration.py
- tests/test_taskledger_layout6_primary.py
issues: []
prs: []
sources:
- git:ac5e71c9ab060bcf08b3545a5e743346fd86ba691b4005da5582dc1c807670d0
contributors:
- '@holgern'
breaking: false
internal: false
order: 2
---

---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0001
release_version: v0.1.4
kind: added
summary: Added reviewed resolution of expired Taskledger layout 5 implementation locks
  with preserved lock evidence
status: accepted
audience: null
scopes: []
source_refs:
- git:7af161f702be82c24ef1e025c6258ee996d26b500ea8c69fcae45fcc7d4ba013
paths:
- docs/PORTING.md
- ledgermigrate/benchmark/runner.py
- ledgermigrate/cli.py
- ledgermigrate/provider.py
- ledgermigrate/tools/taskledger/migrations/layout5_lock_review.py
- ledgermigrate/tools/taskledger/migrations/layout5_uuid_migration.py
- ledgermigrate/tools/taskledger/provider.py
- tests/test_benchmark.py
- tests/test_cli.py
- tests/test_taskledger_layout5_migration.py
issues: []
prs: []
sources:
- git:7af161f702be82c24ef1e025c6258ee996d26b500ea8c69fcae45fcc7d4ba013
contributors:
- '@holgern'
breaking: false
internal: false
order: 1
---

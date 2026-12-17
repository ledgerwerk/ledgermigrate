---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0004
release_version: v0.1.2
kind: fixed
summary: Fixed migration of proven empty Taskledger reservations and added reviewable
  recovery of incomplete task identities
status: accepted
audience: null
scopes: []
source_refs:
- git:553be92266087baca81de03021ae41220bbaeaa7d719357094a760dfe0988b50
paths:
- ledgermigrate/tools/taskledger/migrations/layout5_uuid_migration.py
- ledgermigrate/tools/taskledger/migrations/layout6_apply.py
- ledgermigrate/tools/taskledger/migrations/layout6_attribution.py
- ledgermigrate/tools/taskledger/migrations/layout6_incomplete.py
- ledgermigrate/tools/taskledger/migrations/layout6_plan.py
- ledgermigrate/tools/taskledger/migrations/layout6_primary.py
- ledgermigrate/tools/taskledger/provider.py
- ledgermigrate/tools/taskledger/recovery.py
- tests/test_taskledger_layout5_migration.py
- tests/test_taskledger_layout6_attribution.py
- tests/test_taskledger_layout6_plan.py
issues: []
prs: []
sources:
- git:553be92266087baca81de03021ae41220bbaeaa7d719357094a760dfe0988b50
contributors:
- '@holgern'
breaking: false
internal: false
order: 4
---

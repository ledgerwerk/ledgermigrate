---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0003
release_version: v0.1.2
kind: fixed
summary: Fixed preservation of Taskledger namespace migration receipts in backups
  without merging them into the shared mount
status: accepted
audience: null
scopes: []
source_refs:
- git:8bbb52b31b1f1f2595a428190d1ffda6ddaac9e1bf12098e06a115ef79add7b8
paths:
- ledgermigrate/tools/taskledger/migrations/layout6_apply.py
- tests/test_taskledger_layout6_plan.py
issues: []
prs: []
sources:
- git:8bbb52b31b1f1f2595a428190d1ffda6ddaac9e1bf12098e06a115ef79add7b8
contributors:
- '@holgern'
breaking: false
internal: false
order: 3
---

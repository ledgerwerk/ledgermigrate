---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0001
release_version: v0.1.1
kind: fixed
summary: Fixed preservation of reviewed canonical task bundles during Taskledger identity
  resolution
status: accepted
audience: null
scopes: []
source_refs:
- git:b3abab5be802d3614846c27a33cb3d0a1308cee7dfaabb16184064a4b47298e4
paths:
- ledgermigrate/tools/taskledger/migrations/layout6_apply.py
- ledgermigrate/tools/taskledger/migrations/layout6_attribution.py
- ledgermigrate/tools/taskledger/migrations/layout6_plan.py
- ledgermigrate/tools/taskledger/migrations/layout6_primary.py
- tests/test_taskledger_layout6_attribution.py
- tests/test_taskledger_layout6_plan.py
- tests/test_taskledger_layout6_primary.py
issues: []
prs: []
sources:
- git:b3abab5be802d3614846c27a33cb3d0a1308cee7dfaabb16184064a4b47298e4
contributors:
- '@holgern'
breaking: false
internal: false
order: 1
---

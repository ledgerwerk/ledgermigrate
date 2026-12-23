---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0001
release_version: v0.1.3
kind: fixed
summary: Fixed backup preservation of receipt-backed empty task directories during
  Taskledger layout 7 migration
status: accepted
audience: null
scopes: []
source_refs:
- git:9ea418e33f16a953b8ab3c5a7ba07dcf3509df8e8a5c314adb9c03898bcfaa9e
paths:
- docs/PORTING.md
- ledgermigrate/tools/taskledger/migrations/layout6_apply.py
- ledgermigrate/tools/taskledger/migrations/layout6_attribution.py
- ledgermigrate/tools/taskledger/migrations/layout6_mixed_recovery.py
- ledgermigrate/tools/taskledger/migrations/layout6_plan.py
- ledgermigrate/tools/taskledger/migrations/layout6_primary.py
- ledgermigrate/tools/taskledger/migrations/layout6_secondary_merge.py
- ledgermigrate/tools/taskledger/recovery.py
- tests/test_taskledger_layout6_attribution.py
- tests/test_taskledger_layout6_plan.py
- tests/test_taskledger_layout6_recovery.py
- tests/test_taskledger_layout6_secondary_merge.py
issues: []
prs: []
sources:
- git:9ea418e33f16a953b8ab3c5a7ba07dcf3509df8e8a5c314adb9c03898bcfaa9e
contributors:
- '@holgern'
breaking: false
internal: false
order: 1
---

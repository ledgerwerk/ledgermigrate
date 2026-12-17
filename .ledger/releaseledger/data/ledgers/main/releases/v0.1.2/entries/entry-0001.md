---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0001
release_version: v0.1.2
kind: fixed
summary: Fixed preservation of foreign migration journals and creation of required
  directories during Archledger migration
status: accepted
audience: null
scopes: []
source_refs:
- git:b33e940ba07f492b3009bdb53d855aa649033c0b89ac626252820e4f65149bbf
paths:
- README.md
- benchmarks/archledger.toml
- docs/PORTING.md
- ledgermigrate/benchmark/data/archledger.toml
- ledgermigrate/tools/archledger/migrations/project_layout_v10.py
- ledgermigrate/tools/archledger/provider.py
- tests/test_archledger_project_layout_apply.py
- tests/test_archledger_project_layout_plan.py
issues: []
prs: []
sources:
- git:b33e940ba07f492b3009bdb53d855aa649033c0b89ac626252820e4f65149bbf
contributors:
- '@holgern'
breaking: false
internal: false
order: 1
---
